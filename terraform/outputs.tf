output "env_file_lines" {
  description = "Paste these into your .env file."
  value       = <<-EOT
    PIPELINE_MODE=gcp
    GCP_PROJECT_ID=${var.project_id}
    GCP_REGION=${var.region}
    GCS_BUCKET=${google_storage_bucket.lake.name}
    DATAPROC_SUBNET=${google_compute_subnetwork.dataproc.self_link}
    DATAPROC_SERVICE_ACCOUNT=${google_service_account.pipeline.email}
  EOT
}
