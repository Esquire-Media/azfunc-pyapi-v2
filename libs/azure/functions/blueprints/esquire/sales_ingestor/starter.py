from azure.durable_functions import Blueprint, DurableOrchestrationClient
from azure.functions import HttpRequest, HttpResponse
from libs.azure.key_vault import KeyVaultClient
from libs.utils.oauth2.tokens.microsoft import ValidateMicrosoft
from libs.utils.oauth2.tokens import TokenValidationError
from libs.utils.logging import AzureTableHandler
from uuid import UUID
import orjson as json, logging, os
import asyncio
import re
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

bp = Blueprint()
_MAX_REPLACEMENT_BATCHES = 10

# initialize logging features
__handler = AzureTableHandler()
__logger = logging.getLogger("salesIngestor.logger")
if __handler not in __logger.handlers:
    __logger.addHandler(__handler)


@bp.route(route="esquire/sales_ingestor/starter", methods=["POST"])
@bp.durable_client_input(client_name="client")
async def starter_salesIngestor(req: HttpRequest, client: DurableOrchestrationClient):
    logger = logging.getLogger("salesIngestor.logger")
    logger.setLevel(logging.INFO)

    try:
        payload = json.loads(req.get_body().decode("utf-8"))
    except Exception:
        logger.exception("Invalid JSON payload")
        return HttpResponse(status_code=400, body="Invalid JSON payload.")
    
    #validate the format of the incoming payload
    valid_schema = validate_schema(payload)
    if valid_schema.get("status") == "error":
        return HttpResponse(
            status_code=400,
            body=f"Malformed payload: {valid_schema['error']}"
            )

    # Normalize optional batch IDs; the orchestrator handles the replacement branch.
    if "replace_batches" in payload:
        payload["replace_batches"] = [
            str(UUID(batch_id)) for batch_id in payload["replace_batches"]
        ]

    # validate the MS bearer token to ensure the user is authorized to make requests
    try:
        validator = ValidateMicrosoft(
            tenant_id=os.environ['MS_TENANT_ID'], 
            client_id=os.environ['MS_CLIENT_ID']
        )
        authorization = req.headers.get('authorization')
        headers = validator(authorization)
    except TokenValidationError as e:
        return HttpResponse(status_code=401, body=f"TokenValidationError: {e}")
    
    # Resolve uploader only from validated claims or the corresponding directory user.
    try:
        payload['metadata']['uploader'] = await resolve_uploader_email(headers, authorization)
    except UploaderResolutionError as e:
        logger.warning("Uploader resolution failed: %s; claim names=%s", e, sorted(headers))
        return HttpResponse(status_code=422, body=str(e))
    except UploaderLookupError as e:
        logger.warning("Uploader directory lookup failed: %s", e)
        return HttpResponse(status_code=503, body="Unable to resolve uploader from Microsoft Graph.")
    # Start the same orchestration for both ordinary and replacement uploads.
    instance_id = await client.start_new(
        orchestration_function_name="orchestrator_salesIngestor",
        client_input=payload,
    )

    # add instance info to the logging table for usage metrics
    # ensure that each value is json serializable
    logger.info(
        msg="started",
        extra={"context": {"PartitionKey": "salesIngestor", "RowKey": instance_id, **{k:v if isinstance(v, str) else json.dumps(v).decode() for k,v in payload.items()}}},
    )

    return client.create_check_status_response(req, instance_id)

class UploaderResolutionError(ValueError):
    """The validated token does not identify a user with a usable email."""


class UploaderLookupError(RuntimeError):
    """Microsoft Graph could not complete the directory lookup."""


def _email_value(value):
    if not isinstance(value, str):
        return None
    value = value.strip()
    # Guest-account UPNs such as user_example.com#EXT#@tenant.onmicrosoft.com
    # are directory identifiers, not usable uploader email addresses.
    if "#ext#" in value.casefold():
        return None
    if not re.fullmatch(
        r'[^@\s<>,;:()\\"]+@(?:[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?\.)+'
        r"[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?",
        value,
    ):
        return None
    return value


def _claim_email_values(value):
    # Scan values, not claim names; support nested JSON and multi-valued claims.
    if isinstance(value, dict):
        for item in value.values():
            yield from _claim_email_values(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from _claim_email_values(item)
    else:
        email = _email_value(value)
        if email:
            yield email


async def resolve_uploader_email(claims, authorization):
    if claims.get("idtyp") == "app":
        raise UploaderResolutionError("An application-only token has no human uploader.")

    email = _email_value(claims.get("preferred_username"))
    if email:
        return email

    # Accept a unique email-shaped value from any validated claim. If there
    # are several distinct addresses, resolve the signed-in user via Graph.
    candidates = {}
    for email in _claim_email_values(claims):
        candidates.setdefault(email.casefold(), email)
    if len(candidates) == 1:
        return next(iter(candidates.values()))

    return await asyncio.to_thread(_lookup_uploader_email, authorization)


def _graph_access_token(authorization):
    parts = authorization.split() if isinstance(authorization, str) else []
    if len(parts) != 2 or parts[0].lower() != "bearer":
        raise UploaderResolutionError("A user bearer token is required for Graph lookup.")

    # Retrieve Graph credentials only when the delegated lookup is needed.
    try:
        client = KeyVaultClient("graph-service")
        client_id = client.get_secret("client-id").value
        client_secret = client.get_secret("client-secret").value
        tenant_id = client.get_secret("tenant-id").value
    except Exception as e:
        raise UploaderLookupError(f"Graph Key Vault lookup: {type(e).__name__}") from None

    if not all(isinstance(value, str) and value.strip() for value in (client_id, client_secret, tenant_id)):
        raise UploaderLookupError("Graph Key Vault credentials are incomplete.")

    # Redeem the same validated API access token for a delegated Graph token.
    # Request only User.Read; no application permissions or managed identity.
    try:
        tenant_id = UUID(tenant_id)
        request = Request(
            f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token",
            data=urlencode({
                "client_id": client_id,
                "client_secret": client_secret,
                "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                "assertion": parts[1],
                "requested_token_use": "on_behalf_of",
                "scope": "https://graph.microsoft.com/User.Read",
            }).encode("utf-8"),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            method="POST",
        )
        with urlopen(request, timeout=10) as response:
            result = json.loads(response.read())
    except HTTPError as e:
        raise UploaderLookupError(f"Microsoft OBO token exchange HTTP {e.code}") from None
    except Exception as e:
        raise UploaderLookupError(f"Microsoft OBO token exchange: {type(e).__name__}") from None

    graph_token = result.get("access_token") if isinstance(result, dict) else None
    if not isinstance(graph_token, str) or not graph_token.strip():
        raise UploaderLookupError("Microsoft OBO exchange returned no access token.")
    return graph_token


def _lookup_uploader_email(authorization):
    graph_token = _graph_access_token(authorization)
    try:
        request = Request(
            "https://graph.microsoft.com/v1.0/me?$select=mail,userPrincipalName",
            headers={
                "Authorization": f"Bearer {graph_token}",
                "Accept": "application/json",
            },
        )
        with urlopen(request, timeout=10) as response:
            profile = json.loads(response.read())
    except HTTPError as e:
        if e.code == 404:
            raise UploaderResolutionError("Token does not identify a directory user.") from None
        raise UploaderLookupError(f"Graph HTTP {e.code}") from None
    except Exception as e:
        # Never log tokens, API response bodies, or raw claim values.
        raise UploaderLookupError(f"Graph request: {type(e).__name__}") from None

    if not isinstance(profile, dict):
        raise UploaderLookupError("Graph returned an invalid user profile.")

    email = _email_value(profile.get("mail")) or _email_value(profile.get("userPrincipalName"))
    if not email:
        raise UploaderResolutionError("Directory user has no usable email or sign-in address.")
    return email


def validate_schema(settings):
    if not isinstance(settings, dict):
        return {"status": "error", "error": "Payload must be an object"}
    # primary sections
    for section in [
        "fields",
        "metadata",
        ]:
        if not isinstance(settings.get(section), dict) or not settings[section]:
            return {"status": "error", "error": f"Missing or invalid {section}"}
        
    # required metadata information
    for metadata in [
        "tenant_id",
        "blob_id"
        ]:
        value = settings['metadata'].get(metadata)
        if not isinstance(value, str) or not value.strip():
            return {"status": "error", "error": f"Missing or invalid {metadata} metadata"}

    # required field sections
    for subsection in [
        "billing",
        "shipping",
        "order_info"
        ]:
        if not isinstance(settings['fields'].get(subsection), dict) or not settings['fields'][subsection]:
            return {"status": "error", "error": f"Missing or invalid {subsection} fields"}
        
    for field in [
        "order_num",
        "sale_date"
        ]:
        value = settings['fields']['order_info'].get(field)
        if not isinstance(value, str) or not value.strip():
            return {"status": "error", "error": f"Missing or invalid {field} order field"}

    if "replace_batches" in settings:
        batch_ids = settings["replace_batches"]
        if not isinstance(batch_ids, list) or len(batch_ids) > _MAX_REPLACEMENT_BATCHES:
            return {"status": "error", "error": f"replace_batches must be a list of at most {_MAX_REPLACEMENT_BATCHES} UUIDs"}
        canonical = []
        for batch_id in batch_ids:
            if not isinstance(batch_id, str):
                return {"status": "error", "error": "Replacement IDs must be UUID strings"}
            try:
                canonical.append(str(UUID(batch_id)))
            except ValueError:
                return {"status": "error", "error": f"Invalid replacement batch UUID: {batch_id}"}
        if len(set(canonical)) != len(canonical):
            return {"status": "error", "error": "Duplicate IDs in replace_batches"}

    return {"status":"successful"}
