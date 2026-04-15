@echo off
echo Starting FinStream services...

:: DynamoDB Local
start "DynamoDB" java -Djava.library.path=C:\dynamodb-local\DynamoDBLocal_lib -jar C:\dynamodb-local\DynamoDBLocal.jar -sharedDb -inMemory -port 8000

timeout /t 3 /nobreak >nul

:: Init tables (ignore errors if already exist)
set AWS_ACCESS_KEY_ID=dummy
set AWS_SECRET_ACCESS_KEY=dummy
set AWS_DEFAULT_REGION=us-east-1
"C:\Program Files\Amazon\AWSCLIV2\aws.exe" dynamodb create-table --table-name Events --attribute-definitions AttributeName=symbol,AttributeType=S AttributeName=timestampSeqId,AttributeType=S --key-schema AttributeName=symbol,KeyType=HASH AttributeName=timestampSeqId,KeyType=RANGE --billing-mode PAY_PER_REQUEST --endpoint-url http://localhost:8000 >nul 2>&1
"C:\Program Files\Amazon\AWSCLIV2\aws.exe" dynamodb create-table --table-name Aggregations --attribute-definitions AttributeName=symbolWindow,AttributeType=S AttributeName=timestamp,AttributeType=S --key-schema AttributeName=symbolWindow,KeyType=HASH AttributeName=timestamp,KeyType=RANGE --billing-mode PAY_PER_REQUEST --endpoint-url http://localhost:8000 >nul 2>&1
"C:\Program Files\Amazon\AWSCLIV2\aws.exe" dynamodb create-table --table-name ConsumerOffsets --attribute-definitions AttributeName=partitionId,AttributeType=S --key-schema AttributeName=partitionId,KeyType=HASH --billing-mode PAY_PER_REQUEST --endpoint-url http://localhost:8000 >nul 2>&1
"C:\Program Files\Amazon\AWSCLIV2\aws.exe" dynamodb put-item --table-name ConsumerOffsets --item "{\"partitionId\":{\"S\":\"consumer-0\"},\"lastSequenceId\":{\"N\":\"0\"},\"lastUpdated\":{\"S\":\"1970-01-01T00:00:00Z\"}}" --endpoint-url http://localhost:8000 >nul 2>&1

:: Producer
start "Producer" cmd /c "set DYNAMODB_ENDPOINT=http://localhost:8000 && set CONSUMER_URL=http://localhost:8081 && set AWS_ACCESS_KEY_ID=dummy && set AWS_SECRET_ACCESS_KEY=dummy && set AWS_DEFAULT_REGION=us-east-1 && set PORT=8090 && java -jar D:\java\finstream\producer\build\libs\producer-0.1.0.jar"

:: Consumer
start "Consumer" cmd /c "set DYNAMODB_ENDPOINT=http://localhost:8000 && set AWS_ACCESS_KEY_ID=dummy && set AWS_SECRET_ACCESS_KEY=dummy && set AWS_DEFAULT_REGION=us-east-1 && D:\java\finstream\consumer\consumer.exe"

:: Dashboard
start "Dashboard" cmd /c "set PRODUCER_URL=http://localhost:8090 && set CONSUMER_URL=http://localhost:8081 && java -jar D:\java\finstream\dashboard\build\libs\dashboard-0.1.0.jar"

echo All services started.
echo   DynamoDB:  http://localhost:8000
echo   Producer:  http://localhost:8090
echo   Consumer:  http://localhost:8081
echo   Dashboard: http://localhost:8082
