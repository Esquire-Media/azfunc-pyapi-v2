# File: /libs/azure/functions/blueprints/esquire/audiences/builder/activities/DeviceIds.py

from azure.durable_functions import Blueprint
from azure.storage.blob import (
    BlobClient,
    BlobSasPermissions,
    generate_blob_sas,
)
from datetime import datetime
from dateutil.relativedelta import relativedelta
from urllib.parse import unquote
import os, uuid
import logging
import time

from azure.core.exceptions import (
    ServiceRequestError,
    ServiceResponseError,
    HttpResponseError,
)

bp = Blueprint()


def _retry_blob_operation(operation, *args, max_retries: int = 5, delay: float = 1.0, **kwargs):
    for attempt in range(max_retries + 1):
        try:
            return operation(*args, **kwargs)
        except (ServiceRequestError, ServiceResponseError, HttpResponseError) as exc:
            if isinstance(exc, HttpResponseError):
                if exc.status_code not in (408, 429, 500, 502, 503, 504):
                    raise

            if attempt == max_retries:
                raise

            logging.warning(
                "Blob operation %s failed: %s | retry=%s/%s",
                operation.__name__, type(exc).__name__, attempt + 1, max_retries,
            )
            time.sleep(delay)


@bp.activity_trigger(input_name="ingress")
def activity_esquireAudienceBuilder_formatDeviceIds(ingress: dict):
    # Initialize the destination BlobClient
    output_blob = BlobClient.from_connection_string(
        conn_str=os.environ[ingress["destination"]["conn_str"]],
        container_name=ingress["destination"]["container_name"],
        blob_name=ingress["destination"].get(
            "blob_name",
            "{}/{}.csv".format(ingress["destination"]["blob_prefix"], uuid.uuid4().hex),
        ),
        connection_timeout=60,
        read_timeout=300,
        retry_total=0,
        retry_connect=0,
        retry_read=0,
        retry_status=0,
    )

    # Create new blob with header prefixed
    block_header = str(uuid.uuid4())
    block_data = str(uuid.uuid4())

    _retry_blob_operation(
        output_blob.stage_block,
        block_id=block_header,
        data=b"deviceid\n",
    )
    _retry_blob_operation(
        output_blob.stage_block_from_url,
        block_id=block_data,
        source_url=ingress["source"],
    )
    _retry_blob_operation(
        output_blob.commit_block_list,
        [block_header, block_data],
    )

    # Generate a SAS token for the destination blob with read permissions
    sas_token = generate_blob_sas(
        account_name=output_blob.account_name,
        container_name=output_blob.container_name,
        blob_name=output_blob.blob_name,
        account_key=output_blob.credential.account_key,
        permission=BlobSasPermissions(read=True),
        expiry=datetime.utcnow() + relativedelta(days=2),
    )

    # Return the URL of the destination blob with the SAS token
    return unquote(output_blob.url) + "?" + sas_token
