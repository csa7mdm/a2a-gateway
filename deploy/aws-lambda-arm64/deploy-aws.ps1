$ErrorActionPreference = "Stop"
$samDir = "d:\workspace\Me\_scratch\a2a-aws-sam-pack"
Push-Location $samDir
try {
    sam build
    sam deploy --stack-name a2a-gateway-graviton --region us-east-1 --capabilities CAPABILITY_IAM --resolve-s3 --no-confirm-changeset
} finally {
    Pop-Location
}
