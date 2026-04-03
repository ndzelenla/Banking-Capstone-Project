# complete_spark_setup.py
import os
import sys
import urllib.request
import tarfile
import ssl
import time

print("=" * 60)
print("Complete Spark Setup")
print("=" * 60)

# Disable SSL verification for problematic networks
ssl._create_default_https_context = ssl._create_unverified_context

# Paths
SPARK_HOME = r"C:\Users\nsamm\spark"
DOWNLOAD_FILE = r"C:\Users\nsamm\spark-3.5.5-bin-hadoop3.tgz"

# URLs to try (in order)
urls = [
    "https://archive.apache.org/dist/spark/spark-3.5.5/spark-3.5.5-bin-hadoop3.tgz",
    "https://dlcdn.apache.org/spark/spark-3.5.5/spark-3.5.5-bin-hadoop3.tgz",
    "https://mirrors.estointernet.in/apache/spark/spark-3.5.5/spark-3.5.5-bin-hadoop3.tgz"
]

# Step 1: Download Spark
print("\nStep 1: Downloading Spark (this may take a few minutes)...")
print("=" * 60)

downloaded = False
for url in urls:
    try:
        print(f"\nTrying: {url}")
        
        def progress(block_num, block_size, total_size):
            downloaded_mb = block_num * block_size / (1024*1024)
            if total_size > 0:
                percent = min(100, downloaded_mb * 100 / (total_size/(1024*1024)))
                print(f"\rProgress: {percent:.1f}% ({downloaded_mb:.1f} MB)", end='')
        
        urllib.request.urlretrieve(url, DOWNLOAD_FILE, progress)
        print("\n✓ Download successful!")
        
        # Check file size
        file_size = os.path.getsize(DOWNLOAD_FILE) / (1024*1024)
        if file_size > 100:
            print(f"✓ File size: {file_size:.1f} MB")
            downloaded = True
            break
        else:
            print(f"⚠ File too small: {file_size:.1f} MB. Trying next mirror...")
            os.remove(DOWNLOAD_FILE)
            
    except Exception as e:
        print(f"\n✗ Failed: {e}")
        continue

if not downloaded:
    print("\n✗ Could not download Spark automatically.")
    print("\nPlease manually download from:")
    print("https://spark.apache.org/downloads.html")
    print("Choose version 3.5.5 and 'Pre-built for Apache Hadoop'")
    print(f"Save the file to: {DOWNLOAD_FILE}")
    input("\nPress Enter after you have downloaded the file...")
    
    if not os.path.exists(DOWNLOAD_FILE):
        print("✗ File not found. Exiting.")
        sys.exit(1)

# Step 2: Extract Spark
print("\n" + "=" * 60)
print("Step 2: Extracting Spark")
print("=" * 60)

try:
    # Remove old spark directory if exists
    if os.path.exists(SPARK_HOME):
        import shutil
        print(f"Removing old Spark installation at {SPARK_HOME}")
        shutil.rmtree(SPARK_HOME)
    
    print("Extracting...")
    with tarfile.open(DOWNLOAD_FILE, "r:gz") as tar:
        tar.extractall(r"C:\Users\nsamm")
    
    # Find extracted directory
    extracted = [d for d in os.listdir(r"C:\Users\nsamm") 
                 if d.startswith("spark-") and os.path.isdir(os.path.join(r"C:\Users\nsamm", d))]
    
    if extracted:
        extracted_dir = os.path.join(r"C:\Users\nsamm", extracted[0])
        print(f"✓ Extracted to: {extracted_dir}")
        
        # Move to spark directory
        os.rename(extracted_dir, SPARK_HOME)
        print(f"✓ Moved to: {SPARK_HOME}")
        
except Exception as e:
    print(f"✗ Extraction failed: {e}")
    sys.exit(1)

# Step 3: Verify installation
print("\n" + "=" * 60)
print("Step 3: Verifying Installation")
print("=" * 60)

bin_dir = os.path.join(SPARK_HOME, "bin")
if os.path.exists(bin_dir):
    print(f"✓ bin directory exists")
    
    spark_submit = os.path.join(bin_dir, "spark-submit.cmd")
    if os.path.exists(spark_submit):
        print(f"✓ spark-submit.cmd found")
    else:
        spark_submit = os.path.join(bin_dir, "spark-submit")
        if os.path.exists(spark_submit):
            print(f"✓ spark-submit found")
        else:
            print("⚠ spark-submit not found")
    
    jars_dir = os.path.join(SPARK_HOME, "jars")
    if os.path.exists(jars_dir):
        jar_count = len([f for f in os.listdir(jars_dir) if f.endswith('.jar')])
        print(f"✓ {jar_count} JAR files found")
else:
    print(f"✗ bin directory not found at {bin_dir}")
    sys.exit(1)

print("\n" + "=" * 60)
print("✓ Spark installation complete!")
print("=" * 60)
print(f"Spark is installed at: {SPARK_HOME}")
print("\nNow run your PySpark application.")