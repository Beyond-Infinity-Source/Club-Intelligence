"""Basic silver -> gold aggregation.

This script reads the silver parquet file and produces a small aggregated gold dataset.
"""
import os
import argparse
import pandas as pd
from dotenv import load_dotenv

from ..utils.storage import upload_file_to_s3


def to_gold(silver_dir, gold_dir):
    os.makedirs(gold_dir, exist_ok=True)
    silver_path = os.path.join(silver_dir, 'silver.parquet')
    if not os.path.exists(silver_path):
        print('No silver data found')
        return

    df = pd.read_parquet(silver_path)
    # Example aggregation: sum amounts by account or product
    group_key = 'account_id' if 'account_id' in df.columns else df.columns[0]
    if 'amount' in df.columns:
        agg = df.groupby(group_key)['amount'].sum().reset_index()
    else:
        agg = df.groupby(group_key).size().reset_index(name='count')

    out_path = os.path.join(gold_dir, 'gold.csv')
    agg.to_csv(out_path, index=False)
    print(f'Wrote gold data to {out_path}')

    load_dotenv()
    s3_bucket = os.getenv('S3_BUCKET')
    s3_endpoint = os.getenv('S3_ENDPOINT')
    s3_access = os.getenv('AWS_ACCESS_KEY_ID')
    s3_secret = os.getenv('AWS_SECRET_ACCESS_KEY')

    if s3_bucket:
        key = os.path.basename(out_path)
        upload_file_to_s3(out_path, s3_bucket, key, endpoint_url=s3_endpoint, aws_access_key_id=s3_access, aws_secret_access_key=s3_secret)


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--silver-dir', default='data/silver')
    p.add_argument('--gold-dir', default='data/gold')
    args = p.parse_args()
    to_gold(args.silver_dir, args.gold_dir)
