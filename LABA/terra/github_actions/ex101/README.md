# Deploy an S3 bucket with GitHub Actions and Terraform

This small example shows how a GitHub Actions workflow can use Terraform to create an AWS S3 bucket. The workflow file is kept in this example's `.github/workflows` folder so all example code is together. **This is a learning copy and does not run from this location:** GitHub Actions only loads workflows from the repository-level `.github/workflows` folder. To run it, move the file there and adjust its working directory and path filters for your repository.

The workflow uses GitHub's OpenID Connect (OIDC) integration to get short-lived AWS credentials. It does not store AWS access keys in GitHub.

## What you need

- An AWS account.
- A GitHub repository that contains this folder.
- Terraform 1.10 or newer for the one-time setup below.
- An AWS IAM role that trusts your GitHub repository through OIDC and can manage the demo S3 bucket and the Terraform state bucket.

## 1. Create a Terraform state bucket

Terraform needs to save its state between workflow runs. Create a separate, private S3 bucket for the state before using this example. Its name must be globally unique.

For example, with the AWS CLI:

```sh
aws s3api create-bucket --bucket my-unique-terraform-state-bucket --region us-east-1
aws s3api put-bucket-versioning \
  --bucket my-unique-terraform-state-bucket \
  --versioning-configuration Status=Enabled
```

For regions other than `us-east-1`, the `create-bucket` command also needs a `--create-bucket-configuration LocationConstraint=YOUR_REGION` option.

Edit the `backend "s3"` block in `main.tf` and set its `bucket` and `region` to the name and region of your state bucket. This backend region is independent of `AWS_REGION`: the backend region locates the state bucket, while `AWS_REGION` sets the region where Terraform creates the demo bucket. The backend bucket is only for Terraform state; Terraform creates a different demo bucket.

## 2. Set up AWS access with GitHub OIDC

In AWS, configure the GitHub OIDC identity provider for `token.actions.githubusercontent.com` (audience: `sts.amazonaws.com`) and create an IAM role that trusts tokens from your repository's `main` branch. The trust policy should restrict the audience to `sts.amazonaws.com` and the subject to `repo:OWNER/REPOSITORY:ref:refs/heads/main`, replacing `OWNER/REPOSITORY` with your GitHub owner and repository. Give the role only the permissions needed to manage the demo bucket and read and write the state bucket.

AWS GitHub OIDC Setup — Steps 1–7
1. Create OIDC Identity Provider
   - Open AWS IAM → Identity providers → Add provider.
   - Provider type: OpenID Connect.
   - Provider URL: https://token.actions.githubusercontent.com
   - Audience: sts.amazonaws.com
   - GitHub organization: your GitHub owner.
2. Create IAM Role
   - Go to IAM → Roles → Create role.
   - Select Web identity.
   - Identity provider: token.actions.githubusercontent.com.
   - Audience: sts.amazonaws.com.
   - Name: github-terraform-demo
3. Configure Trust Policy
   - Allow sts:AssumeRoleWithWebIdentity.
   - Restrict the audience to sts.amazonaws.com.
   - Restrict the subject to repo:OWNER/REPOSITORY:ref:refs/heads/main.
4. Create S3 Permissions Policy
   - Go to IAM → Policies → Create policy.
   - Select JSON.
   - For testing, use:
   {
     "Version": "2012-10-17",
     "Statement": [{
       "Effect": "Allow",
       "Action": "s3:*",
       "Resource": "*"
     }]
   }

   Name: GitHubTerraformS3Policy
5. Attach the Policy
   - Open your IAM Role: github-terraform-demo
   - Select Permissions → Add permissions.
   - Attach the S3 policy: GitHubTerraformS3Policy
6. Copy the Role ARN
   - Open the IAM Role.
   - Copy its ARN, for example:
     arn:aws:iam::123456789012:role/github-terraform-demo
7. In your GitHub repository, open **Settings → Secrets and variables → Actions → Variables** and add:

| Variable | Example | Purpose |
| --- | --- | --- |
| `AWS_ROLE_ARN` | `arn:aws:iam::123456789012:role/github-terraform-demo` | IAM role assumed by the workflow |
| `AWS_REGION` | `us-east-1` | Region for AWS resources |

The workflow reads these two repository variables using `vars.*`. The demo bucket name is hard-coded in `main.tf`, so no `TF_BUCKET_NAME` repository variable is needed. S3 bucket names are shared globally; if the hard-coded name is already taken, change it in `main.tf`. Use an IAM trust policy restricted to your repository and branch; do not allow every GitHub repository to assume the role.

## 3. Deploy

To run the workflow, copy `.github/workflows/terraform-ex101.yml` to the repository-level `.github/workflows/terraform-ex101.yml`, then commit and push to `main`. You can also start it manually from the **Actions** tab using **Run workflow**. The copy stored inside this example folder is not picked up by GitHub Actions.

The workflow runs `terraform init`, `terraform validate`, `terraform plan`, and `terraform apply`. After it succeeds, the S3 bucket name and ARN are available as Terraform outputs in the workflow logs.

## Clean up

To remove the demo bucket, run `terraform destroy` locally after configuring AWS credentials and the same AWS region. Keep the state bucket until you are sure you no longer need the Terraform state.

## Notes

- The demo bucket name is hard-coded in `main.tf` and must be globally unique; change it there if the name is taken.
- The example blocks public access to the demo bucket.
- The state bucket must exist before `terraform init`; Terraform cannot create the bucket that stores its own state in the same first run.
- This is a learning example. Review IAM permissions, state protection, and deployment approvals before adapting it for production.
