# verify_spark.py
import os
import sys
import subprocess

# Use raw strings for Windows paths
JAVA_HOME = r"C:\Users\nsamm\.jdk\jdk-17.0.18+8"
SPARK_HOME = r"C:\Users\nsamm\spark"

print("=" * 60)
print("Verifying Spark Installation")
print("=" * 60)

# Check if Spark directory exists
if not os.path.exists(SPARK_HOME):
    print(f"✗ Spark not found at {SPARK_HOME}")
    print("Please download Spark to this location")
    sys.exit(1)
else:
    print(f"✓ Spark directory exists: {SPARK_HOME}")

# Check bin directory
bin_dir = os.path.join(SPARK_HOME, "bin")
if not os.path.exists(bin_dir):
    print(f"✗ bin directory not found at {bin_dir}")
    sys.exit(1)
else:
    print(f"✓ bin directory exists")

# Check for spark-submit
spark_submit_cmd = os.path.join(bin_dir, "spark-submit.cmd")
spark_submit = os.path.join(bin_dir, "spark-submit")

if os.path.exists(spark_submit_cmd):
    print(f"✓ spark-submit.cmd found")
    spark_submit_path = spark_submit_cmd
elif os.path.exists(spark_submit):
    print(f"✓ spark-submit found (without .cmd)")
    spark_submit_path = spark_submit
else:
    print(f"✗ spark-submit not found")
    print("\nListing bin directory contents:")
    try:
        files = os.listdir(bin_dir)
        for file in files[:20]:  # Show first 20 files
            print(f"  {file}")
    except Exception as e:
        print(f"  Could not list directory: {e}")
    sys.exit(1)

# Check jars directory
jars_dir = os.path.join(SPARK_HOME, "jars")
if os.path.exists(jars_dir):
    try:
        jar_count = len([f for f in os.listdir(jars_dir) if f.endswith('.jar')])
        print(f"✓ jars directory found with {jar_count} JAR files")
    except:
        print(f"✓ jars directory exists")
else:
    print(f"✗ jars directory not found at {jars_dir}")

# Test spark-submit
print("\n" + "=" * 60)
print("Testing spark-submit")
print("=" * 60)

try:
    result = subprocess.run(
        [spark_submit_path, "--version"],
        capture_output=True,
        text=True,
        timeout=10,
        shell=True
    )
    if result.returncode == 0:
        print("✓ spark-submit works!")
        output = result.stderr if result.stderr else result.stdout
        print(output.split('\n')[0])
    else:
        print(f"✗ spark-submit returned error code: {result.returncode}")
        if result.stderr:
            print(f"Error: {result.stderr[:200]}")
except Exception as e:
    print(f"✗ Failed to run spark-submit: {e}")

print("\n" + "=" * 60)
print("Installation verification complete")
print("=" * 60)