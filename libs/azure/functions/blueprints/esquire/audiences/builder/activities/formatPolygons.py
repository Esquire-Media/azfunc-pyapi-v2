# File: /libs/azure/functions/blueprints/esquire/audiences/builder/activities/formatPolygons.py

from azure.durable_functions import Blueprint
from azure.storage.blob import (
    BlobClient,
    BlobSasPermissions,
    generate_blob_sas,
)
from io import BytesIO
import logging
import time
from azure.core.exceptions import (
    ServiceRequestError,
    ServiceResponseError,
    HttpResponseError,
)
from datetime import datetime
from dateutil.relativedelta import relativedelta
from urllib.parse import unquote
import os, pandas as pd, orjson as json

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


def _download_blob(input_blob: BlobClient) -> bytes:
    return input_blob.download_blob().readall()



@bp.activity_trigger(input_name="ingress")
def activity_esquireAudienceBuilder_formatPolygons(ingress: dict):
    """
    Formats polygon data from a CSV file into a JSON format and uploads it to a destination blob.

    This activity reads polygon data from a source blob, processes it to extract features, converts the data into JSON format, and uploads the JSON data to a destination blob.

    Parameters:
    ingress (dict): A dictionary containing source and destination blob information.
        {
            "source": str,
            "destination": dict
        }

    Returns:
    str: The URL of the destination blob with a SAS token for read access.

    Raises:
    Exception: If an error occurs during the blob operations.
    """
    # Apply identical network settings to both blob clients.
    client_options = dict(
        connection_timeout=60,
        read_timeout=300,
        retry_total=0,
        retry_connect=0,
        retry_read=0,
        retry_status=0,
    )

    # Retry the entire download, including reading the response body.
    with BlobClient.from_blob_url(ingress["source"], **client_options) as input_blob:
        df = pd.read_csv(BytesIO(_retry_blob_operation(_download_blob, input_blob)))
        container_name = input_blob.container_name
        blob_name = input_blob.blob_name + ".json"

    # Process the CSV once, outside the retry loop.
    payload = json.dumps(
        [
            feature
            for item in df["polygon"].apply(eval)
            for feature in item.get("features", [])
        ]
    )

    with BlobClient.from_connection_string(
        conn_str=os.environ[ingress["destination"]["conn_str"]],
        container_name=container_name,
        blob_name=blob_name,
        **client_options,
    ) as output_blob:
        _retry_blob_operation(output_blob.upload_blob, payload, overwrite=True)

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
