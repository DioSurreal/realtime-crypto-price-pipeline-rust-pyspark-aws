provider "aws" {
  region = "ap-southeast-1" # สิงคโปร์ ใกล้บ้านเรา เสถียรสุด
}

resource "random_id" "bucket_suffix" {
  byte_length = 4
}

resource "aws_s3_bucket" "crypto_lakehouse" {
  bucket = "my-crypto-lakehouse-${random_id.bucket_suffix.hex}" 

  tags = {
    Name        = "Crypto Lakehouse"
    Environment = "Dev"
    Project     = "Rust-Spark-Pipeline"
  }
}

resource "aws_s3_object" "layers" {
  for_each = toset(["bronze/", "silver/", "gold/", "checkpoints/"])
  bucket   = aws_s3_bucket.crypto_lakehouse.id
  key      = each.value
}

# 4. แสดงชื่อ Bucket ที่สร้างเสร็จออกมาทางจอภาพ
output "bucket_name" {
  value = aws_s3_bucket.crypto_lakehouse.id
}

terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}
