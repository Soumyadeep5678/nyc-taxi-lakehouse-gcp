# Everything the cloud pipeline needs, in one `terraform apply`:
# a data-lake bucket, two BigQuery datasets, a least-privilege service account,
# and a private subnet for Dataproc Serverless.

terraform {
  required_version = ">= 1.5"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

locals {
  apis = [
    "bigquery.googleapis.com",
    "compute.googleapis.com",
    "dataproc.googleapis.com",
    "iam.googleapis.com",
    "storage.googleapis.com",
  ]
  sa_member = "serviceAccount:${google_service_account.pipeline.email}"
}

resource "google_project_service" "apis" {
  for_each           = toset(local.apis)
  service            = each.value
  disable_on_destroy = false
}

# ---- Data lake -------------------------------------------------------------
resource "google_storage_bucket" "lake" {
  name                        = var.bucket_name
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = var.force_destroy

  # Rejected rows are for debugging only; delete them after 30 days.
  lifecycle_rule {
    condition {
      age            = 30
      matches_prefix = ["quarantine/"]
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.apis]
}

# ---- Warehouse -------------------------------------------------------------
resource "google_bigquery_dataset" "raw" {
  dataset_id                 = "nyc_taxi_raw"
  location                   = var.region
  description                = "Clean trips loaded from the lake, plus quality reports."
  delete_contents_on_destroy = var.force_destroy
  depends_on                 = [google_project_service.apis]
}

resource "google_bigquery_dataset" "analytics" {
  dataset_id                 = "nyc_taxi_analytics"
  location                   = var.region
  description                = "dbt models: star schema and dashboard aggregates."
  delete_contents_on_destroy = var.force_destroy
  depends_on                 = [google_project_service.apis]
}

# ---- Service account with only the access it needs -----------------------
resource "google_service_account" "pipeline" {
  account_id   = "taxi-pipeline"
  display_name = "NYC taxi pipeline (Dataproc + BigQuery loads)"
  depends_on   = [google_project_service.apis]
}

resource "google_project_iam_member" "pipeline" {
  for_each = toset(["roles/bigquery.jobUser", "roles/dataproc.worker"])
  project  = var.project_id
  role     = each.value
  member   = local.sa_member
}

resource "google_storage_bucket_iam_member" "lake_rw" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectAdmin"
  member = local.sa_member
}

resource "google_bigquery_dataset_iam_member" "raw_editor" {
  dataset_id = google_bigquery_dataset.raw.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = local.sa_member
}

resource "google_bigquery_dataset_iam_member" "analytics_editor" {
  dataset_id = google_bigquery_dataset.analytics.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = local.sa_member
}

# Lets you (the operator) start Dataproc batches that run as this service account.
resource "google_service_account_iam_member" "operator_can_use_sa" {
  count              = var.operator_email == "" ? 0 : 1
  service_account_id = google_service_account.pipeline.name
  role               = "roles/iam.serviceAccountUser"
  member             = "user:${var.operator_email}"
}

# ---- Network for Dataproc Serverless --------------------------------------
# Dataproc Serverless needs a subnet with Private Google Access, and its workers
# must be able to talk to each other on all ports.
resource "google_compute_network" "vpc" {
  name                    = "taxi-pipeline-vpc"
  auto_create_subnetworks = false
  depends_on              = [google_project_service.apis]
}

resource "google_compute_subnetwork" "dataproc" {
  name                     = "taxi-dataproc"
  region                   = var.region
  network                  = google_compute_network.vpc.id
  ip_cidr_range            = "10.10.0.0/24"
  private_ip_google_access = true
}

resource "google_compute_firewall" "dataproc_internal" {
  name          = "taxi-dataproc-internal"
  network       = google_compute_network.vpc.name
  source_ranges = [google_compute_subnetwork.dataproc.ip_cidr_range]

  allow {
    protocol = "tcp"
  }
  allow {
    protocol = "udp"
  }
  allow {
    protocol = "icmp"
  }
}
