import json

import boto3

import logging

from datetime import datetime

logger = logging.getLogger()

logger.setLevel(logging.INFO)

def lambda_handler(event, context):
    ec2 = boto3.client('ec2')
    current_date = datetime.now().strftime("%Y-%m-%d")

    try:
       response = ec2.create_snapshot(
          VolumeId='vol-123456',
          Description='My Ec2 Snapshot',
          TagSpecifications=[
             {
               'ResourceType': 'snapshot',
                'Tags': [ 
                  {
                    'Key': 'Name',
                     'Value': f" My EC2 snapshot {current_date}"
                  }          
                ]
             }
           ]
         )
        logger.info(f"Successfully created snapshot: {json.dumps(response, default=str)}")
        
