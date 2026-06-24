"""Basic raw -> silver transformation.

This script reads JSON Lines files from a raw directory, normalizes records,
and writes parquet files to the silver directory.
"""
import os
import argparse
import glob
import json
import pandas as pd
from jsonschema import validate, ValidationError
from dotenv import load_dotenv

from ..utils.storage import upload_file_to_s3


def to_silver(raw_dir, silver_dir):
    os.makedirs(silver_dir, exist_ok=True)
    files = glob.glob(os.path.join(raw_dir, '*.jsonl'))
    frames = []
    bad_dir = os.path.join(raw_dir, 'bad')
    os.makedirs(bad_dir, exist_ok=True)

    load_dotenv()
    s3_bucket = os.getenv('S3_BUCKET')
    s3_endpoint = os.getenv('S3_ENDPOINT')
    s3_access = os.getenv('AWS_ACCESS_KEY_ID')
    s3_secret = os.getenv('AWS_SECRET_ACCESS_KEY')

    # load schema if present
    schema_path = os.path.join(os.path.dirname(__file__), '..', 'schemas', 'transaction_schema.json')
    schema = None
    try:
        with open(schema_path, 'r', encoding='utf-8') as sf:
            schema = json.load(sf)
    except Exception:
        schema = None
    for f in files:
        with open(f, 'r', encoding='utf-8') as fh:
            objs = []
            for l in fh:
                if not l.strip():
                    continue
                try:
                    obj = json.loads(l)
                except Exception:
                    # store bad raw
                    badfile = os.path.join(bad_dir, os.path.basename(f) + '.bad')
                    with open(badfile, 'a', encoding='utf-8') as bf:
                        bf.write(l)
                    continue

                if schema:
                    try:
                        validate(instance=obj, schema=schema)
                    except ValidationError as e:
                        badfile = os.path.join(bad_dir, os.path.basename(f) + '.schema_reject')
                        with open(badfile, 'a', encoding='utf-8') as bf:
                            bf.write(json.dumps({'error': str(e), 'record': obj}) + '\n')
                        continue

                objs.append(obj)

            if not objs:
                continue
            df = pd.json_normalize(objs)
            frames.append(df)

    if not frames:
        print('No raw files found')
        return

    full = pd.concat(frames, ignore_index=True)
    out_path = os.path.join(silver_dir, 'silver.parquet')
    full.to_parquet(out_path, index=False)
    print(f'Wrote silver data to {out_path}')

    # optional upload to S3
    if s3_bucket:
        key = os.path.basename(out_path)
        upload_file_to_s3(out_path, s3_bucket, key, endpoint_url=s3_endpoint, aws_access_key_id=s3_access, aws_secret_access_key=s3_secret)


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--raw-dir', default='data/raw')
    p.add_argument('--silver-dir', default='data/silver')
    args = p.parse_args()
    to_silver(args.raw_dir, args.silver_dir)
