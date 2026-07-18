
import functools
import boto3
import os
import subprocess
import traceback
import functools

from shared_codes.utils.config_utils import get_current_branch

##
def download_config(dump_path, config_type):

    assert config_type in ["data", "execution"], "Invalid config type"
    
    # Create an S3 client
    s3_client = boto3.client('s3', aws_access_key_id=os.environ['AWS_ACCESS'], aws_secret_access_key=os.environ['AWS_SECRET'])

    # Specify the S3 bucket name
    bucket_name = "suman-crypto-files"
    
    ##
    if config_type == "data":
        raise NotImplementedError("Data config not implemented")
    
    elif config_type == "execution":
        object_key = "phalguna_pairs_mangal_exec_tradefi_config"
    
    # Specify the S3 object key (file path in S3)
    if get_current_branch() == "dev":
        suffix = "dev.json"

    elif get_current_branch() == "main":
        suffix = "prod.json"

    elif get_current_branch() == "uat":
        suffix = "uat.json"
        
    # Download the file
    object_key = object_key + "." + suffix
    
    s3_client.download_file(bucket_name, object_key, dump_path)

    print("Download completed!")
    