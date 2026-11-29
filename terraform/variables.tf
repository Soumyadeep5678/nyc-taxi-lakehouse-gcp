variable "project_id" {
  description = "Your Google Cloud project id."
  type        = string
}

variable "region" {
  description = "Region for the bucket, datasets and Dataproc. Keep them together: BigQuery loads need a co-located bucket."
  type        = string
  default     = "us-central1"
}

variable "bucket_name" {
  description = "Globally unique bucket name, e.g. <project-id>-taxi-lake."
  type        = string
}

variable "operator_email" {
  description = "Your Google account email, so you can run Dataproc batches as the pipeline service account. Leave empty to skip."
  type        = string
  default     = ""
}

variable "force_destroy" {
  description = "Allow `terraform destroy` to delete a non-empty bucket and datasets. Fine for a portfolio project."
  type        = bool
  default     = true
}
