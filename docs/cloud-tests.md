# Cloud tests

For maintainers: how to connect real accounts to the
[`Cloud Tests`](https://github.com/aljasem-tech/multids/blob/main/.github/workflows/cloud-tests.yml) workflow, which
tests S3, Athena, AWS Secrets Manager, Azure Blob Storage and Google Cloud Storage. It runs every Monday and on request.
Each cloud is optional, and one without variables is skipped.

The workflow signs in with a short-lived token of GitHub, so no keys are stored. Only jobs of this repository that use
the environment `cloud` can sign in. Use an account, subscription or project that holds nothing else. One run uploads a
few hundred megabytes and deletes them again; storage rules remove what an interrupted run leaves behind. Set a budget
alert all the same.

## 1. The environment

In the repository settings, open **Environments**, create `cloud`, and allow only the branch `main` to use it.

## 2. AWS

The template creates a bucket, a database and workgroup for Athena, and a role that can use nothing else. Run this with
an administrator of the account:

```bash
aws cloudformation deploy --stack-name multids-it --template-file tools/cloud/aws.yaml --capabilities CAPABILITY_IAM
aws cloudformation describe-stacks --stack-name multids-it --query "Stacks[0].Outputs"
```

If the account already has the identity provider `token.actions.githubusercontent.com`, add
`--parameter-overrides CreateIdentityProvider=false`. Accounts that use Lake Formation permissions must also allow the
role to use the database `multids_it`.

| Repository variable | Value |
|---------------------|-------|
| `CLOUD_AWS_ROLE` | Output `RoleArn` |
| `CLOUD_AWS_BUCKET` | Output `BucketName` |
| `CLOUD_AWS_REGION` | Output `Region` |

## 3. Azure

Choose a storage account name that is still free:

```bash
ACCOUNT=multidsit123 GROUP=multids-it REPO=aljasem-tech/multids
az group create --name $GROUP --location westeurope
az storage account create --name $ACCOUNT --resource-group $GROUP --sku Standard_LRS --allow-blob-public-access false
az storage container-rm create --storage-account $ACCOUNT --name multids-it

APP=$(az ad app create --display-name multids-it --query appId --output tsv)
az ad sp create --id $APP
az ad app federated-credential create --id $APP --parameters "{
  \"name\": \"github\",
  \"issuer\": \"https://token.actions.githubusercontent.com\",
  \"subject\": \"repo:$REPO:environment:cloud\",
  \"audiences\": [\"api://AzureADTokenExchange\"]
}"
SCOPE=$(az storage account show --name $ACCOUNT --resource-group $GROUP --query id --output tsv)
az role assignment create --assignee $APP --role "Storage Blob Data Contributor" --scope $SCOPE
az account show --query "{tenant: tenantId, subscription: id}"
echo $APP
```

Then add a rule under **Lifecycle management** of the storage account that deletes blobs after one day.

| Repository variable | Value |
|---------------------|-------|
| `CLOUD_AZURE_CLIENT_ID` | The last line of the output |
| `CLOUD_AZURE_TENANT_ID` | `tenant` |
| `CLOUD_AZURE_SUBSCRIPTION_ID` | `subscription` |
| `CLOUD_AZURE_ACCOUNT_URL` | `https://<account>.blob.core.windows.net` |
| `CLOUD_AZURE_CONTAINER` | `multids-it` |

Presigned URLs are not tested, because they need an account key.

## 4. Google Cloud

Bucket names are unique across Google Cloud, so choose your own:

```bash
PROJECT=my-project BUCKET=multids-it-123 REPO=aljasem-tech/multids
gcloud config set project $PROJECT
gcloud services enable iamcredentials.googleapis.com sts.googleapis.com
gcloud storage buckets create gs://$BUCKET --location=europe-west1 --uniform-bucket-level-access --soft-delete-duration=0
echo '{"rule": [{"action": {"type": "Delete"}, "condition": {"age": 1}}]}' > lifecycle.json
gcloud storage buckets update gs://$BUCKET --lifecycle-file=lifecycle.json

ACCOUNT=multids-it@$PROJECT.iam.gserviceaccount.com
gcloud iam service-accounts create multids-it
gcloud storage buckets add-iam-policy-binding gs://$BUCKET --member=serviceAccount:$ACCOUNT --role=roles/storage.admin

gcloud iam workload-identity-pools create github --location=global
gcloud iam workload-identity-pools providers create-oidc github --location=global --workload-identity-pool=github \
  --issuer-uri=https://token.actions.githubusercontent.com --attribute-mapping=google.subject=assertion.sub \
  --attribute-condition="assertion.sub == 'repo:$REPO:environment:cloud'"
POOL=$(gcloud iam workload-identity-pools describe github --location=global --format="value(name)")
gcloud iam service-accounts add-iam-policy-binding $ACCOUNT --role=roles/iam.workloadIdentityUser \
  --member="principal://iam.googleapis.com/$POOL/subject/repo:$REPO:environment:cloud"
echo "$POOL/providers/github"
```

| Repository variable | Value |
|---------------------|-------|
| `CLOUD_GOOGLE_PROVIDER` | The last line of the output |
| `CLOUD_GOOGLE_SERVICE_ACCOUNT` | `multids-it@<project>.iam.gserviceaccount.com` |
| `CLOUD_GOOGLE_PROJECT` | The project |
| `CLOUD_GOOGLE_BUCKET` | The bucket |

## 5. Run

Add the variables under **Settings > Secrets and variables > Actions > Variables**, and start the workflow:

```bash
gh workflow run "Cloud Tests"
```

When the Athena tests pass, remove "experimental" from the README, [Support](support.md),
[When to use multids](when-to-use.md) and the docstrings of both Athena connectors.

To remove everything again, empty the bucket and delete the CloudFormation stack `multids-it`, the Azure resource group
and app registration, and the Google project.
