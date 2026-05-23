# Interview AWS Account - User Guide

## Overview

You have isolated access to AWS services, meaning your work is private and cannot be accessed by other users.

---

## Account Details

| Item | Value |
|------|-------|
| **AWS Region** | `us-west-2` (Oregon) |
| **Shared S3 Bucket** | `interview-shared-bucket-zto` |

---

## Important: Naming Convention

All resources you create **MUST** be prefixed with your username. Without the correct prefix, you will receive an "Access Denied" error.

| Your Username | Required Prefix |
|---------------|-----------------|
| user1 | `user1-` |
| user2 | `user2-` |

### Examples

| Service | Correct Name | Incorrect Name (will fail) |
|---------|--------------|---------------------------|
| S3 Bucket | `user1-my-bucket` | `my-bucket` |
| Glue Job | `user1-etl-job` | `etl-job` |
| Glue Database | `user1_mydb` (underscore) | `mydb` |
| DynamoDB Table | `user1-orders` | `orders` |
| Lambda Function | `user1-processor` | `processor` |

> **Note:** Glue databases use underscore (`_`) instead of hyphen (`-`) due to Glue naming restrictions.

---

## Available Services

### 1. Amazon S3

You can store data in S3 using two methods:

**Option A: Create your own bucket**

**Option B: Use the shared bucket**


---

### 2. AWS Glue

#### Creating a Glue Job

1. Go to AWS Glue Console → Jobs
2. Click "Create job"
3. **Job name must start with your prefix**: `user1-my-job`
4. Select the IAM role provided (e.g., `AWSGlueServiceRole`)
5. Configure your job script and settings

#### Creating a Glue Database

```sql
-- In Glue or Athena, use underscore prefix
CREATE DATABASE user1_mydb;
```

#### Glue Interactive Sessions

When creating interactive sessions (notebooks), use your prefix:
- Session name: `user1-analysis-session`

#### Viewing Job Logs

Your Glue job logs will be available at:
```
/aws/glue/user1-*
```

---

### 3. Amazon DynamoDB

#### Creating a Table

1. Go to DynamoDB Console → Tables
2. Click "Create table"
3. **Table name must start with your prefix**: `user1-my-table`
4. Configure partition key and other settings

#### Using AWS CLI

```bash
# Create table
aws dynamodb create-table \
    --table-name user1-my-table \
    --attribute-definitions AttributeName=id,AttributeType=S \
    --key-schema AttributeName=KeyType=HASH \
    --billing-mode PAY_PER_REQUEST \
    --region us-west-2

# Put item
aws dynamodb put-item \
    --table-name user1-my-table \
    --item '{"id": {"S": "123"}, "name": {"S": "test"}}' \
    --region us-west-2

# Query table
aws dynamodb scan --table-name user1-my-table --region us-west-2
```

---

### 4. AWS Lambda

#### Creating a Function

1. Go to Lambda Console → Functions
2. Click "Create function"
3. **Function name must start with your prefix**: `user1-my-function`
4. Select runtime (Python, Node.js, etc.)
5. Use the provided execution role

---

### 5. Amazon CloudWatch

#### Viewing Logs

Your logs are isolated to resources with your prefix:
- Glue job logs: `/aws/glue/user1-*`
- Lambda logs: `/aws/lambda/user1-*`

To view logs:
1. Go to CloudWatch Console → Log groups
2. Search for your prefix (e.g., `user1`)
3. Click on the log group to view log streams

---

## AWS CLI Configuration

### Setting Up Credentials

Add your credentials to `~/.aws/credentials`:

```ini
[interview]
aws_access_key_id = YOUR_ACCESS_KEY
aws_secret_access_key = YOUR_SECRET_KEY
region = us-west-2
```

### Using the Profile

```bash
# Use --profile flag
aws s3 ls --profile interview

# Or set environment variable
export AWS_PROFILE=interview
aws s3 ls
```

---

## Common Errors and Solutions

### Error: "Access Denied"

**Cause:** Resource name doesn't have your prefix.

**Solution:** Ensure all resource names start with your username prefix (e.g., `user1-`).

```bash
# Wrong - will fail
aws s3 mb s3://my-bucket

# Correct
aws s3 mb s3://user1-my-bucket
```

### Error: "Resource not found"

**Cause:** Trying to access another user's resource or wrong region.

**Solution:**
1. Verify you're using your own prefix
2. Confirm you're in `us-west-2` region

---

## Quick Reference

| Service | Prefix Format | Example |
|---------|---------------|---------|
| S3 Bucket | `userX-*` | `user1-data-bucket` |
| S3 Shared Path | `interview-shared-bucket-zto/userX/` | `interview-shared-bucket-zto/user1/data/` |
| Glue Job | `userX-*` | `user1-etl-job` |
| Glue Database | `userX_*` (underscore) | `user1_analytics` |
| Glue Crawler | `userX-*` | `user1-crawler` |
| Glue Session | `userX-*` | `user1-notebook` |
| DynamoDB Table | `userX-*` | `user1-orders` |
| Lambda Function | `userX-*` | `user1-processor` |
| CloudWatch Logs | `/aws/*/userX-*` | `/aws/glue/user1-job` |

---

## Support

If you encounter issues not covered in this guide, please contact the interview coordinator.

---

*Replace `user1` with your assigned username throughout this guide.*
