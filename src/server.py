import json
import os
import re

import requests
from flask import Flask, jsonify, request, send_file
from flask import Request as RequestBase
from flask_restx import Resource, fields, reqparse
from qwc_services_core.api import Api, CaseInsensitiveArgument, create_model
from qwc_services_core.auth import auth_manager, get_identity, optional_auth
from qwc_services_core.runtime_config import RuntimeConfig
from qwc_services_core.tenant_handler import TenantHandler, TenantPrefixMiddleware, TenantSessionInterface
from qwc_services_core.translator import Translator
from werkzeug.datastructures import FileStorage
from werkzeug.exceptions import BadRequest

from data_service import DataService


class Request(RequestBase):
    """Custom Flask Request subclass"""
    def on_json_loading_failed(self, e):
        """Always return detailed JSON decode error, not only in debug mode"""
        raise BadRequest(f'Failed to decode JSON object: {e}')


# Flask application
app = Flask(__name__)
# use custom Request subclass
app.request_class = Request
# Flask-RESTPlus Api
api = Api(app, version='1.0', title='Data service API',
          description="""API for QWC Data service.""",
          default_label='Data edit operations', doc='/api/'
)
# Omit X-Fields header in docs
app.config['RESTPLUS_MASK_SWAGGER'] = False
# disable verbose 404 error message
app.config['ERROR_404_HELP'] = False

auth = auth_manager(app, api)

# create tenant handler
tenant_handler = TenantHandler(app.logger)
app.wsgi_app = TenantPrefixMiddleware(app.wsgi_app)
app.session_interface = TenantSessionInterface()

def data_service_handler():
    """Get or create a DataService instance for a tenant."""
    tenant = tenant_handler.tenant()
    handler = tenant_handler.handler('data', 'data', tenant)
    if handler is None:
        config_handler = RuntimeConfig("data", app.logger, 'qwc-data-service.json')
        config = config_handler.tenant_config(tenant)
        handler = tenant_handler.register_handler(
            'data', tenant, DataService(tenant, app.logger, config))
    return handler

def verify_captcha(identity, captcha_response):
    """ Validate a captcha response."""
    # if authenticated, skip captcha validation
    if identity:
        return True
    tenant = tenant_handler.tenant()
    config_handler = RuntimeConfig("data", app.logger, 'qwc-data-service.json')
    config = config_handler.tenant_config(tenant)
    site_key = config.get("recaptcha_site_secret_key")
    if not site_key:
        app.logger.info(
            "recaptcha_site_secret_key is not set, skipping verification"
        )
        return True

    # send request to reCAPTCHA API
    app.logger.info("Verifying captcha response token")
    url = 'https://www.google.com/recaptcha/api/siteverify'
    params = {
        'secret': site_key,
        'response': captcha_response
    }
    response = requests.post(
        url, data=params, timeout=60
    )

    if response.status_code != requests.codes.ok:
        # handle server error
        app.logger.error(f"Could not verify captcha response token:\n\n{response.text}")
        return False

    # check response
    res = json.loads(response.text)
    if res['success']:
        app.logger.info("Captcha verified")
        return True
    else:
        app.logger.warning(f"Captcha verification failed: {res}")

    return False


class FeatureId(fields.Raw):
    def format(self, value):
        if isinstance(value, int):
            return value
        else:
            return str(value)

class KeepEmptyDict(fields.Nested):
    def output(self, key, obj, **kwargs):
        if not obj.get(key):
            return {}
        return super().output(key, obj, **kwargs)


### Api models

geojson_crs_properties = create_model(api, 'CRS Properties', [
    ['name', fields.String(required=True, description='OGC CRS URN',
                           example='urn:ogc:def:crs:EPSG::3857')],
])

geojson_crs = create_model(api, 'CRS', [
    ['type', fields.String(required=True, description='CRS type',
                           example='name')],
    ['properties', fields.Nested(geojson_crs_properties, required=True,
                                 description='CRS properties')]
])

geojson_geometry = create_model(api, 'Geometry', [
    ['type', fields.String(required=True, description='Geometry type',
                           example='Point')],
    ['coordinates', fields.Raw(required=True, description='Coordinates',
                               example=[950598.0, 6004010.0])]
])

# Feature
def geojson_feature(with_bbox_and_crs):
    return create_model(api, 'Feature', [
    ['type', fields.String(required=True, description='Feature',
                           example='Feature')],
    ['id', FeatureId(required=True, description='Feature ID',
                     example=123)],
    ['geometry', fields.Nested(geojson_geometry, required=False,
                               allow_null=True,
                               description='Feature geometry')],
    ['properties', fields.Raw(required=True,
                              description='Feature properties',
                              example={'name': 'Example', 'type': 2, 'num': 4})]
] + ([
    ['crs', fields.Nested(geojson_crs, required=False, allow_null=True,
                          description='Coordinate reference system')],
    ['bbox', fields.Raw(required=False, allow_null=True,
                        description=(
                            'Extent of feature as [minx, miny, maxx, maxy]'
                        ),
                        example=[950598.0, 6003950.0, 950758.0, 6004010.0])]
] if with_bbox_and_crs else []))

geojson_feature_request = api.inherit('Feature', geojson_feature(True), {
    'defaultedProperties': fields.List(fields.String, required=False)
})

geojson_feature_collection = create_model(api, 'FeatureCollection', [
    ['type', fields.String(required=True, description='FeatureCollection',
                           example='FeatureCollection')],
    ['features', fields.List(fields.Nested(geojson_feature(False)),
                             required=True, description='Features')],
    ['crs', fields.Nested(geojson_crs, required=False, allow_null=True,
                          description='Coordinate reference system')],
    ['numberMatched', fields.Integer(required=False, allow_null=True,
                                     description='Number of matched features')],
    ['numberReturned', fields.Integer(required=False, allow_null=True,
                                      description='Number of returned features')],
    ['bbox', fields.Raw(required=False, allow_null=True,
                        description=(
                            'Extent of features as [minx, miny, maxx, maxy]'
                        ),
                        example=[950598.0, 6003950.0, 950758.0, 6004010.0])]
])

# Relations
relation_feature = api.inherit('Relation Feature', geojson_feature(True), {
    '__status__': fields.String(required=False, description='Feature status'),
    'error': fields.String(required=False, description='Commit error'),
    'error_details': fields.Raw(required=False, description='Commit error details properties')
})

relation_table_features = create_model(api, 'Relation features', [
    ['fk', fields.String(required=True, description='Foreign key field name')],
    ['pk', fields.String(required=True, description='Parent key field name')],
    ['features', fields.List(fields.Nested(relation_feature), required=True, description='Relation features')],
    ['error', fields.Raw(required=False, description='Error details')]
])

relation_values = create_model(api, 'Relations features', [
    ['*', fields.Wildcard(fields.Nested(relation_table_features, required=False, description='Relations features'))]
])

geojson_feature_with_relvals = api.inherit('Feature with relation values', geojson_feature(True), {
    'relationValues': KeepEmptyDict(relation_values,
                                    required=False,
                                    description='Relation table entry')
})

# Keyvals
keyval_records = create_model(api, 'Keyval table record', [
    ['key', fields.Raw(required=True, description='Key')],
    ['value', fields.String(required=True, description='Value')]
])

keyvals_table_entry = create_model(api, 'Keyvals table entry', [
    ['*',  fields.Wildcard(fields.List(fields.Nested(keyval_records),
                           required=False, description='Keyval records'))]
])

keyvals_response = create_model(api, 'Keyval relation values', [
    ['keyvalues', fields.Nested(keyvals_table_entry,
                                required=True,
                                description='Keyval table entry')]
])

# Extent
extent_response = create_model(api, 'BBOX', [
    ['bbox', fields.List(fields.Float, required=True, allow_null=True,
                         description="Extent of feature as [minx, miny, maxx, maxy]",
                         example=[950598.0, 6003950.0, 950758.0, 6004010.0])]
])

# Message response
message_response = create_model(api, 'Message', [
    ['message', fields.String(required=True, description='Response message',
                              example='Dataset feature deleted')]
])

# Feature validation error response
geometry_error = create_model(api, 'Geometry error', [
    ['reason', fields.String(required=True, description='Description',
                             example='Self-intersection')],
    ['location', fields.String(required=False, description='Location as WKT',
                               example='POINT(950598.0 6004010.0)')]
])

feature_validation_response = create_model(api, 'Feature validation error', [
    ['message', fields.String(required=True, description='Error message',
                              example='Feature validation failed')],
    ['validation_errors', fields.List(fields.String(), required=False,
                                      description='Feature validation errors',
                                      example=['Missing GeoJSON geometry'])],
    ['geometry_errors', fields.List(fields.Nested(geometry_error),
                                    required=False,
                                    description='Geometry validation errors')]
])


### Request parsers

index_parser = reqparse.RequestParser(argument_class=CaseInsensitiveArgument)
index_parser.add_argument('bbox')
index_parser.add_argument('crs')
index_parser.add_argument('filter')
index_parser.add_argument('filter_geom')
index_parser.add_argument('fields')
index_parser.add_argument('limit', type=int)
index_parser.add_argument('offset', type=int)
index_parser.add_argument('sortby')

show_parser = reqparse.RequestParser(argument_class=CaseInsensitiveArgument)
show_parser.add_argument('crs')
show_parser.add_argument('fields')

feature_multipart_parser = reqparse.RequestParser(argument_class=CaseInsensitiveArgument)
feature_multipart_parser.add_argument('feature', help='The GeoJSON serialized feature', required=True, location='form')
feature_multipart_parser.add_argument('file_document', help='File attachments', type=FileStorage, location='files')
feature_multipart_parser.add_argument('g-recaptcha-response', help="Recaptcha response", location='form')

get_attachment_parser = reqparse.RequestParser(argument_class=CaseInsensitiveArgument)
get_attachment_parser.add_argument('file', required=True)

get_relations_parser = reqparse.RequestParser(argument_class=CaseInsensitiveArgument)
get_relations_parser.add_argument('tables', required=True)
get_relations_parser.add_argument('crs')

keyvals_parser = reqparse.RequestParser(argument_class=CaseInsensitiveArgument)
keyvals_parser.add_argument('tables', required=True)
keyvals_parser.add_argument('filter')

dataset_keyvals_parser = reqparse.RequestParser(argument_class=CaseInsensitiveArgument)
dataset_keyvals_parser.add_argument('key', required=True)
dataset_keyvals_parser.add_argument('value', required=True)
dataset_keyvals_parser.add_argument('filter', required=False)


### Routes

@api.route('/<path:dataset>/')
@api.response(400, 'Bad request')
@api.response(404, 'Dataset not found or permission error')
@api.param('dataset', 'Dataset ID')
class FeatureCollection(Resource):
    @api.doc('index')
    @api.response(405, 'Dataset not readable')
    @api.param('bbox', 'Bounding box as `<minx>,<miny>,<maxx>,<maxy>`')
    @api.param('crs', 'Client coordinate reference system, e.g. `EPSG:3857`')
    @api.param(
        'filter', 'JSON serialized array of filter expressions: '
        '`[["<name>", "<op>", <value>],"and|or",["<name>","<op>",<value>]]`')
    @api.param(
        'filter_geom', 'GeoJSON serialized geometry, used as intersection geometry filter')
    @api.param('fields', 'Comma separated list of field names to return')
    @api.param('limit', 'Feature count limit')
    @api.param('offset', 'Feature count offset')
    @api.param('sortby', 'Feature sort order, as a comma separated list `(-)field1,(-)field2,...`')
    @api.expect(index_parser)
    @api.marshal_with(geojson_feature_collection, skip_none=True)
    @optional_auth
    def get(self, dataset):
        """Get dataset features

        Return dataset features inside bounding box and matching filter as a
        GeoJSON FeatureCollection.
        """
        app.logger.debug(f"Processing GET (index) on /{dataset}/")
        translator = Translator(app, request)
        args = index_parser.parse_args()
        bbox = args['bbox']
        crs = args['crs']
        filterexpr = args['filter']
        filter_geom = args['filter_geom']
        filter_fields = [field for field in (args['fields'] or "").split(",") if field != '']
        limit = args['limit']
        offset = args['offset']
        sortby = args['sortby']

        data_service = data_service_handler()
        result = data_service.index(
            get_identity(), translator, dataset, bbox, crs, filterexpr, filter_geom, filter_fields, limit, offset, sortby
        )
        if 'error' not in result:
            return result['feature_collection']
        else:
            error_code = result.get('error_code') or 404
            api.abort(error_code, result['error'])

    @api.doc('create')
    @api.response(405, 'Dataset not creatable')
    @api.response(422, 'Feature validation failed', feature_validation_response)
    @api.expect(geojson_feature_request)
    @api.marshal_with(geojson_feature(True), code=201)
    @optional_auth
    def post(self, dataset):
        """Create a new dataset feature

        Create new dataset feature from a GeoJSON Feature and return it as a
        GeoJSON Feature.
        """
        app.logger.debug(f"Processing POST (create) on /{dataset}/")
        translator = Translator(app, request)

        if request.is_json:
            # parse request data (NOTE: catches invalid JSON)
            feature = api.payload
            if isinstance(feature, dict):
                data_service = data_service_handler()

                result = data_service.create(
                    get_identity(), translator, dataset, feature)
                if 'error' not in result:
                    return result['feature'], 201
                else:
                    error_code = result.get('error_code') or 404
                    error_details = result.get('error_details') or {}
                    api.abort(error_code, result['error'], **error_details)
            else:
                api.abort(400, translator.tr("error.json_is_not_an_object"))
        else:
            api.abort(400, translator.tr("error.request_data_is_not_json"))


@api.route('/<path:dataset>/extent')
@api.response(400, 'Bad request')
@api.response(404, 'Dataset not found or permission error')
@api.param('dataset', 'Dataset ID')
class FeatureCollectionExtent(Resource):
    @api.doc('extent')
    @api.response(405, 'Dataset not readable')
    @api.param('bbox', 'Bounding box as `<minx>,<miny>,<maxx>,<maxy>`')
    @api.param('crs', 'Client coordinate reference system, e.g. `EPSG:3857`')
    @api.param(
        'filter', 'JSON serialized array of filter expressions: '
        '`[["<name>", "<op>", <value>],"and|or",["<name>","<op>",<value>]]`')
    @api.param(
        'filter_geom', 'GeoJSON serialized geometry, used as intersection geometry filter')
    @api.param('fields', 'Comma separated list of field names to return')
    @api.param('limit', 'Feature count limit')
    @api.param('offset', 'Feature count offset')
    @api.param('sortby', 'Feature sort order, as a comma separated list `(-)field1,(-)field2,...`')
    @api.expect(index_parser)
    @api.marshal_with(extent_response)
    @optional_auth
    def get(self, dataset):
        """Get extent of dataset features

        Return the extend of the features matching any specified filter as a
        `[xmin,ymin,xmax,ymax]` array.
        """
        result = FeatureCollection(api).get(dataset)
        if 'error' not in result:
            return {'bbox': result['bbox']}
        else:
            error_code = result.get('error_code') or 404
            api.abort(error_code, result['error'])


@api.route('/<path:dataset>/<id>')
@api.response(404, 'Dataset or feature not found or permission error')
@api.param('dataset', 'Dataset ID')
@api.param('id', 'Feature ID')
class Feature(Resource):
    @api.doc('show')
    @api.response(405, 'Dataset not readable')
    @api.param('crs', 'Client coordinate reference system')
    @api.param('fields', 'Comma separated list of field names to return')
    @api.expect(show_parser)
    @api.marshal_with(geojson_feature(True))
    @optional_auth
    def get(self, dataset, id):
        """Get a dataset feature

        Return dataset feature with ID as a GeoJSON Feature.

        Query parameter:

        <b>crs</b>: Client CRS, e.g. <b>EPSG:3857<b>
        """
        app.logger.debug(f"Processing GET (show) on /{dataset}/{id}")
        translator = Translator(app, request)
        args = show_parser.parse_args()
        crs = args['crs']
        filter_fields = args['fields']

        data_service = data_service_handler()
        result = data_service.show(get_identity(), translator, dataset, id, crs, filter_fields)
        if 'error' not in result:
            return result['feature']
        else:
            api.abort(404, result['error'])

    @api.doc('update')
    @api.response(400, 'Bad request')
    @api.response(405, 'Dataset not updatable')
    @api.response(422, 'Feature validation failed', feature_validation_response)
    @api.expect(geojson_feature_request)
    @api.marshal_with(geojson_feature(True))
    @optional_auth
    def put(self, dataset, id):
        """Update a dataset feature

        Update dataset feature with ID from a GeoJSON Feature and return it as
        a GeoJSON Feature.
        """
        app.logger.debug(f"Processing PUT (update) on /{dataset}/{id}")
        translator = Translator(app, request)
        if request.is_json:
            # parse request data (NOTE: catches invalid JSON)
            feature = api.payload
            if isinstance(feature, dict):
                data_service = data_service_handler()

                result = data_service.update(
                    get_identity(), translator, dataset, id, feature
                )
                if 'error' not in result:
                    return result['feature']
                else:
                    error_code = result.get('error_code') or 404
                    error_details = result.get('error_details') or {}
                    api.abort(error_code, result['error'], **error_details)
            else:
                api.abort(400, translator.tr("error.json_is_not_an_object"))
        else:
            api.abort(400, translator.tr("error.request_data_is_not_json"))

    @api.doc('destroy')
    @api.response(405, 'Dataset not deletable')
    @api.marshal_with(message_response)
    @optional_auth
    def delete(self, dataset, id):
        """Delete a dataset feature

        Delete dataset feature with ID.
        """
        app.logger.debug(f"Processing DELETE (destroy) on /{dataset}/{id}")

        translator = Translator(app, request)

        captcha_response = api.payload.get('g-recaptcha-response') if request.is_json else None
        if not verify_captcha(get_identity(), captcha_response):
            api.abort(400, translator.tr("error.captcha_validation_failed"))

        data_service = data_service_handler()
        result = data_service.destroy(get_identity(), translator, dataset, id)
        if 'error' not in result:
            return {
                'message': translator.tr("error.dataset_feature_deleted")
            }
        else:
            error_code = result.get('error_code') or 404
            api.abort(error_code, result['error'])


@api.route('/<path:dataset>/featurecollection')
@api.response(400, 'Bad request')
@api.response(404, 'Dataset not found or permission error')
@api.param('dataset', 'Dataset ID')
class CreateFeatureCollection(Resource):
    @api.doc('create_collection')
    @api.response(405, 'Dataset not creatable')
    @api.response(422, 'Feature validation failed', feature_validation_response)
    @api.expect(geojson_feature_request)
    @api.marshal_with(geojson_feature_collection, code=201)
    @optional_auth
    def post(self, dataset):
        """Create new dataset features

        Create new dataset features from a GeoJSON FeatureCollection and return it as a
        GeoJSON FeatureCollection.
        """
        app.logger.debug(f"Processing POST (create) on /{dataset}/featurecollection")
        translator = Translator(app, request)

        if not request.is_json:
            api.abort(400, translator.tr("error.request_data_is_not_json"))
        payload = api.payload
        if not isinstance(payload, dict):
            api.abort(400, translator.tr("error.json_is_not_an_object"))
        if payload.get('type') != 'FeatureCollection':
            api.abort(400, translator.tr("error.geojson_must_be_featurecollection"))
        data_service = data_service_handler()
        features = payload.get('features', [])
        created_features = []
        for feature in features:
            result = data_service.create(
                get_identity(), translator, dataset, feature)
            if 'error' in result:
                error_code = result.get('error_code') or 404
                error_details = result.get('error_details') or {}
                error_details['created_features'] = created_features
                api.abort(error_code, result['error'], **error_details)
            created_features.append(result['feature'])
        return {
            'type': 'FeatureCollection',
            'features': created_features
        } ,201


@api.route('/<path:dataset>/multipart')
@api.response(400, 'Bad request')
@api.response(404, 'Dataset not found or permission error')
@api.param('dataset', 'Dataset ID')
class CreateFeatureMultipart(Resource):
    @api.doc('create_multipart')
    @api.response(405, 'Dataset not creatable')
    @api.response(422, 'Feature validation failed', feature_validation_response)
    @api.expect(feature_multipart_parser)
    @api.marshal_with(geojson_feature_with_relvals, code=201)
    @optional_auth
    def post(self, dataset):
        """Create a new dataset feature

        Create new dataset feature from a GeoJSON Feature and return it as a
        GeoJSON Feature.
        """
        app.logger.debug(f"Processing POST (create) on /{dataset}/multipart")
        translator = Translator(app, request)
        args = feature_multipart_parser.parse_args()

        if not verify_captcha(get_identity(), args['g-recaptcha-response']):
            api.abort(400, translator.tr("error.captcha_validation_failed"))

        try:
            feature = json.loads(args['feature'])
        except Exception:
            feature = None
        if not isinstance(feature, dict):
            api.abort(400, translator.tr("error.feature_is_not_an_object"))

        files = dict([entry for entry in request.files.items() if entry[0].startswith("file:")])
        # Set a placeholder value to make attribute validation for required upload fields pass
        for key in request.files:
            parts = key.split(":")
            if parts[0] == 'file':
                field = parts[1]
                feature['properties'][field] = request.files[key].filename

        data_service = data_service_handler()
        result = data_service.create(
            get_identity(), translator, dataset, feature, files
        )
        if 'error' not in result:
            relationValues = data_service.write_relation_values(
                get_identity(), result['feature'], feature.get('relationValues', {}), request.files, translator, True
            )
            # Requery feature because the write_relation_values may change the feature through DB triggers
            crs = feature['crs']['properties']['name'] if feature.get('crs') else None
            show_result = data_service.show(get_identity(), translator, dataset, result['feature']['id'], crs)
            # NOTE: in a corner case of a dataset with a datasource filter expression, it may be that the new feature is
            # excluded by the filter depending on the set attribute values, and "show" will return an error (feature not found).
            # In this case, just return the feature returned by create instead
            feature = show_result['feature'] if 'error' not in show_result else result['feature']
            feature['relationValues'] = relationValues
            return feature, 201

        error_code = result.get('error_code') or 404
        error_details = result.get('error_details') or {}
        api.abort(error_code, result['error'], **error_details)


@api.route('/<path:dataset>/multipart/<id>')
@api.response(404, 'Dataset or feature not found or permission error')
@api.param('dataset', 'Dataset ID')
@api.param('id', 'Feature ID')
class EditFeatureMultipart(Resource):
    @api.doc('edit_multipart')
    @api.response(400, 'Bad request')
    @api.response(405, 'Dataset not updatable')
    @api.response(422, 'Feature validation failed', feature_validation_response)
    @api.expect(feature_multipart_parser)
    @api.marshal_with(geojson_feature_with_relvals)
    @optional_auth
    def put(self, dataset, id):
        """Update a dataset feature

        Update dataset feature with ID from a GeoJSON Feature and return it as
        a GeoJSON Feature.
        """
        app.logger.debug(f"Processing PUT (update) on /{dataset}/multipart/{id}")
        translator = Translator(app, request)
        args = feature_multipart_parser.parse_args()

        if not verify_captcha(get_identity(), args['g-recaptcha-response']):
            api.abort(400, translator.tr("error.captcha_validation_failed"))

        try:
            feature = json.loads(args['feature'])
        except Exception:
            feature = None
        if not isinstance(feature, dict):
            api.abort(400, translator.tr("error.feature_is_not_an_object"))

        files = dict([entry for entry in request.files.items() if entry[0].startswith("file:")])
        # Set a placeholder value to make attribute validation for required upload fields pass
        for key in request.files:
            parts = key.split(":")
            if parts[0] == 'file':
                field = parts[1]
                feature['properties'][field] = request.files[key].filename

        data_service = data_service_handler()
        result = data_service.update(
            get_identity(), translator, dataset, id, feature, files
        )
        if 'error' not in result:
            relationValues = data_service.write_relation_values(
                get_identity(), result['feature'], feature.get('relationValues', {}), request.files, translator
            )
            # Requery feature because the write_relation_values may change the feature through DB triggers
            crs = feature['crs']['properties']['name'] if feature.get('crs') else None
            show_result = data_service.show(get_identity(), translator, dataset, id, crs)
            # NOTE: in a corner case of a dataset with a datasource filter expression, it may be that the new feature is
            # excluded by the filter depending on the set attribute values, and "show" will return an error (feature not found).
            # In this case, just return the feature returned by update instead
            feature = show_result['feature'] if 'error' not in show_result else result['feature']
            feature['relationValues'] = relationValues
            return feature

        error_code = result.get('error_code') or 404
        error_details = result.get('error_details') or {}
        api.abort(error_code, result['error'], **error_details)


@api.route('/<path:dataset>/attachment')
@api.response(404, 'Dataset or feature not found or permission error')
@api.param('dataset', 'Dataset ID')
class AttachmentDownloader(Resource):
    @api.doc('get_attachment')
    @api.param('file', 'The attachment path of the file to download')
    @api.expect(get_attachment_parser)
    @optional_auth
    def get(self, dataset):
        """ Download an attachment """
        app.logger.debug(f"Processing GET (get_attachment) on /{dataset}/attachment")
        translator = Translator(app, request)
        args = get_attachment_parser.parse_args()
        data_service = data_service_handler()
        result = data_service.resolve_attachment(get_identity(), translator, dataset, args['file'])
        if 'error' not in result:
            response = send_file(result['file'], download_name=os.path.basename(result['file']))
            response.headers['X-Content-Type-Options'] = 'nosniff'
            return response
        else:
            error_code = result.get('error_code') or 404
            error_details = result.get('error_details') or {}
            api.abort(error_code, result['error'], **error_details)


@api.route('/relations')
class Relations(Resource):
    @api.doc('get_relations')
    @api.param('tables', 'JSON-Serialized list of the form `[{"table": "<table>", "fk_field": "<fk_field_name>", "fk_val": "<fk_val>", "sort_col": "<sort_col>", "pk_field": "<pk_field>"}]`')  # noqa: E501
    @api.param('crs', 'The map CRS for the returned geometries')
    @api.expect(get_relations_parser)
    @api.marshal_with(relation_values, code=201)
    @optional_auth
    def get(self):
        """ Query relation values """
        app.logger.debug("Processing GET (get_relations)")
        translator = Translator(app, request)
        data_service = data_service_handler()
        args = get_relations_parser.parse_args()
        try:
            relations = json.loads(args['tables'] or [])
        except Exception:
            api.abort(400, translator.tr("error.malformed_request"))
        crs = args['crs'] or None
        ret = {}
        for relation in relations:
            table = relation.get("table")
            fk_field = relation.get("fkField")
            pk_field = relation.get("pkField")
            fk_val = relation.get("fkVal")
            sort_col = relation.get("sortCol")
            if not table or not fk_field or not fk_val:
                app.logger.debug(f"Skipping incomplete relation entry '{relation}'")
                continue
            result = data_service.index(
                get_identity(), translator, table, None, crs, f'[["{fk_field}", "=", "{fk_val}"]]', None, None
            )
            ret[table] = {
                "fk": fk_field,
                "pk": pk_field,
                "features": result['feature_collection']['features'] if 'feature_collection' in result else [],
                "error": result.get('error')
            }
            if sort_col:
                ret[table]['features'].sort(key=lambda f: f["properties"].get(sort_col, f["id"]))
        return ret


@api.route('/<path:dataset>/<id>/relations')
@api.response(404, 'Dataset or feature not found or permission error')
@api.param('dataset', 'Dataset ID')
@api.param('id', 'Feature ID')
class DatasetRelations(Resource):
    @api.doc('get_dataset_relations')
    @api.param('tables', 'Comma separated list of relation tables of the form `tablename:fk_field_name`')
    @api.param('crs', 'The map CRS for the returned geometries')
    @api.expect(get_relations_parser)
    @api.marshal_with(relation_values, code=201)
    @optional_auth
    def get(self, dataset, id):
        """ Query relation values (legacy) """
        app.logger.debug(f"Processing GET (get_dataset_relations) on /{dataset}/{id}/relations")
        translator = Translator(app, request)
        data_service = data_service_handler()
        args = get_relations_parser.parse_args()
        relations = args['tables'] or ""
        crs = args['crs'] or None
        ret = {}
        for relation in relations.split(","):
            try:
                table, fk_field_name, sortcol = (relation + ":").split(":")[0:3]
            except Exception:
                continue
            result = data_service.index(
                get_identity(), translator, table, None, crs, f'[["{fk_field_name}", "=", "{id}"]]', None, None
            )
            ret[table] = {
                "fk": fk_field_name,
                "features": result['feature_collection']['features'] if 'feature_collection' in result else [],
                "error": result.get('error')
            }
            if sortcol:
                ret[table]['features'].sort(key=lambda f: f["properties"][sortcol])
            else:
                ret[table]['features'].sort(key=lambda f: f["id"])
        return ret


@api.route('/keyvals')
class KeyValues(Resource):
    @api.doc('get_keyvals')
    @api.param('tables', 'Comma separated list of keyvalue tables of the form `tablename:key_field_name:value_field_name`')
    @api.param(
        'filter', 'JSON serialized array of filter expressions, the same length as the number of specified tables:'
        '`[[["<name>", "<op>", <value>],"and|or",["<name>","<op>",<value>]], ...]`')
    @api.expect(keyvals_parser)
    @api.marshal_with(keyvals_response, code=201)
    @optional_auth
    def get(self):
        """ Query key-value pairs of multiple datasets. """
        app.logger.debug("Processing GET (get_keyvals) on /keyvals")
        translator = Translator(app, request)
        args = keyvals_parser.parse_args()
        filterexpr = json.loads(args.get('filter') or "[]")

        data_service = data_service_handler()

        keyvals = args['tables'] or ""
        ret = {}
        def natsort(s):
            return [int(t) if t.isdigit() else t.lower() for t in re.split(r'(\d+)', s)]
        for (idx, keyval) in enumerate(keyvals.split(",")):
            try:
                table, key_field_name, value_field_name = keyval.split(":")
            except Exception:
                continue
            ret[table] = []
            kv_filter = json.dumps(filterexpr[idx]) if filterexpr and len(filterexpr) > idx and filterexpr[idx] else None
            result = data_service.index(
                get_identity(), translator, table, None, None, kv_filter, None, [key_field_name, value_field_name]
            )
            if 'feature_collection' in result:
                entries = {}
                for feature in result['feature_collection']['features']:
                    # NOTE: if key_field_name is not in feature.properties, it is the primary key which is stored as feature.id
                    key = feature['properties'].get(key_field_name, feature['id'])
                    value = str(feature['properties'][value_field_name]).strip()
                    entries[key] = value
                ret[table] = [{"key": kv[0], "value": kv[1]} for kv in entries.items()]
                ret[table].sort(key=lambda record: natsort(record["value"]))
            elif 'error' in result:
                app.logger.debug(f"Failed to query relation values for {keyval}: {result['error']}")
        return {"keyvalues": ret}


@api.route('/<path:dataset>/keyvals')
@api.response(404, 'Dataset or feature not found or permission error')
class DatasetKeyValues(Resource):
    @api.doc('dataset_keyvals')
    @api.param('key', 'Key field name')
    @api.param('value', 'Value field name')
    @api.param(
        'filter', 'JSON serialized filter expression: `[["<name>", "<op>", <value>],"and|or",["<name>","<op>",<value>]]`')
    @api.expect(dataset_keyvals_parser)
    @optional_auth
    def get(self, dataset):
        """ Query key-value pairs of a dataset. """
        app.logger.debug(f"Processing GET (dataset_keyvals) on /{dataset}/keyvals")
        translator = Translator(app, request)
        args = dataset_keyvals_parser.parse_args()
        key_field_name = args['key']
        value_field_name = args['value']
        filterexpr = args['filter']

        data_service = data_service_handler()

        def natsort(s):
            return [int(t) if t.isdigit() else t.lower() for t in re.split(r'(\d+)', s)]

        result = data_service.index(
            get_identity(), translator, dataset, None, None, filterexpr, None, [key_field_name, value_field_name]
        )
        ret = []
        if 'feature_collection' in result:
            entries = {}
            for feature in result['feature_collection']['features']:
                key = feature["id"] if key_field_name == "id" else feature['properties'][key_field_name]
                value = str(feature['properties'][value_field_name]).strip()
                entries[key] = value
            ret = [{"key": kv[0], "value": kv[1]} for kv in entries.items()]
            ret.sort(key=lambda record: natsort(record["value"]))
        elif 'error' in result:
            app.logger.debug(
                f"Failed to query relation values for {dataset}:{key_field_name}:{value_field_name}: {result['error']}"
            )
        return ret


""" service info endpoint """
@api.route("/service_info")
class ServiceInfo(Resource):
    def get(self):
        return jsonify({
            "name": "data"
        })

""" schema endpoint """
@api.route("/schema.json")
class ConfigSchema(Resource):
    def get(self):
        with open(RuntimeConfig.schema_path('qwc-data-service.json')) as fh:
            return jsonify(json.load(fh))

""" config validation endpoint """
@api.route("/validate_config")
class ValidateConfig(Resource):
    @api.expect((fields.Raw(), "JSON service config"))
    def post(self):
        handler = RuntimeConfig("data", app.logger, 'qwc-data-service.json')
        config = request.get_json()
        if config is None:
            return jsonify({"errors": "Invalid or missing JSON payload"}), 400

        return jsonify(handler.validate(config))

""" readyness probe endpoint """
@app.route("/ready", methods=['GET'])
def ready():
    return jsonify({"status": "OK"})


""" liveness probe endpoint """
@app.route("/healthz", methods=['GET'])
def healthz():
    return jsonify({"status": "OK"})


# local webserver
if __name__ == '__main__':
    print("Starting Data service...")
    app.run(host='localhost', port=os.environ.get("FLASK_RUN_PORT", 5000), debug=True)
