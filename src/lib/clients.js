// Real AWS SDK v3 client adapters.
//
// These wrap the AWS SDK in the exact small interface the handlers expect
// (getObject / sendMessage / putIfAbsent), so the handler code is identical
// whether it runs against these real clients in Lambda or against the in-memory
// fakes locally. Endpoints are configurable so the same code also works against
// LocalStack if you prefer an emulated-AWS local setup.
//
// This file is only imported by the Lambda entrypoints (not by the local demo
// or the tests), so you can run `npm test` and `npm run demo` without AWS
// credentials.

import { S3Client, GetObjectCommand } from "@aws-sdk/client-s3";
import { SQSClient, SendMessageCommand } from "@aws-sdk/client-sqs";
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient, PutCommand } from "@aws-sdk/lib-dynamodb";

const endpoint = process.env.AWS_ENDPOINT_URL || undefined; // set for LocalStack
const region = process.env.AWS_REGION || "us-east-1";

export function makeS3Adapter(client = new S3Client({ region, endpoint })) {
  return {
    async getObject(bucket, key) {
      const res = await client.send(new GetObjectCommand({ Bucket: bucket, Key: key }));
      return await res.Body.transformToString();
    },
  };
}

export function makeSqsAdapter(queueUrl, client = new SQSClient({ region, endpoint })) {
  return {
    async sendMessage(body) {
      await client.send(new SendMessageCommand({ QueueUrl: queueUrl, MessageBody: body }));
    },
  };
}

export function makeDynamoAdapter(tableName, raw = new DynamoDBClient({ region, endpoint })) {
  const doc = DynamoDBDocumentClient.from(raw);
  return {
    async putIfAbsent(recordId, item) {
      // Conditional write: only succeeds if recordId is not already present.
      // DynamoDB throws ConditionalCheckFailedException on a duplicate, which
      // the processor catches and treats as an idempotent success.
      await doc.send(
        new PutCommand({
          TableName: tableName,
          Item: { recordId, ...item },
          ConditionExpression: "attribute_not_exists(recordId)",
        }),
      );
    },
  };
}
