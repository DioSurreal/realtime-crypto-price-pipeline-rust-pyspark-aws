# 1. กำหนด Provider (บอก Terraform ว่าเราจะใช้ AWS นะ)
provider "aws" {
  region = "ap-southeast-1" # สิงคโปร์ ใกล้บ้านเรา เสถียรสุด
}

# 1. เพิ่ม Resource สำหรับสุ่มตัวเลข (เอามาใช้แทนวันที่)
resource "random_id" "bucket_suffix" {
  byte_length = 4
}

# 2. แก้ไขส่วน S3 Bucket
resource "aws_s3_bucket" "crypto_lakehouse" {
  # ใช้การต่อสตริง (Interpolation) เอาชื่อที่มึงชอบ + เลขสุ่มจากด้านบน
  bucket = "my-crypto-lakehouse-${random_id.bucket_suffix.hex}" 

  tags = {
    Name        = "Crypto Lakehouse"
    Environment = "Dev"
    Project     = "Rust-Spark-Pipeline"
  }
}

# 3. สร้าง Folder จำลอง (Bronze, Silver, Gold)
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
