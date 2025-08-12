import os
import re
import time
from pyspark import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType

# Initialize Spark
sc = SparkContext("local[*]", "SEC_RDD_Parser")
spark = SparkSession(sc)

# Configuration
INPUT_DIR = "C:/codes/Data_Analytics/sec_data"
OUTPUT_DIR = "C:/codes/Data_Analytics/sec_data/parsed_output"
os.makedirs(OUTPUT_DIR, exist_ok=True)

# Schema for output
output_schema = StructType([
    StructField("ticker", StringType()),
    StructField("form", StringType()),
    StructField("filing_date", StringType()),
    StructField("cleaned_text", StringType()),
    StructField("risk_factors", StringType())
])

def find_sec_files(root_dir):
    """Discover all SEC filings in the directory structure"""
    for ticker in os.listdir(root_dir):
        ticker_dir = os.path.join(root_dir, ticker)
        if os.path.isdir(ticker_dir):
            for root, _, files in os.walk(ticker_dir):
                for file in files:
                    if file.endswith(".txt"):
                        yield (
                            ticker,
                            os.path.basename(root),  # form type
                            file.split("_")[-1].replace(".txt", ""),  # date
                            os.path.join(root, file)
                        )

def process_file(record):
    """Process individual filing and extract content"""
    ticker, form, date, path = record
    try:
        with open(path, 'r', encoding='utf-8', errors='ignore') as f:
            text = f.read()
        
        # Clean and normalize text
        clean_text = re.sub(r'<[^>]+>', ' ', text)
        clean_text = re.sub(r'\s+', ' ', clean_text).strip()
        
        # Extract risk factors section if 10-K
        risk_factors = ""
        if form == "10-K":
            match = re.search(
                r'(?i)item\s*1a[.\s]*risk\s*factors(.*?)item\s*1b',
                clean_text,
                re.DOTALL
            )
            risk_factors = match.group(1).strip() if match else ""
        
        return ticker, form, date, clean_text, risk_factors
    
    except Exception as e:
        print(f"❌ Failed {path}: {str(e)}")
        return None

if __name__ == "__main__":
    # 1. Prepare file list
    files = list(find_sec_files(INPUT_DIR))
    total_files = len(files)
    print(f"📂 Found {total_files} filings")
    
    # 2. Process files with progress tracking
    start_time = time.time()
    processed = []
    
    for i, record in enumerate(files):
        result = process_file(record)
        if result:
            processed.append(result)
        
        # Progress reporting
        elapsed = time.time() - start_time
        remaining = (elapsed/(i+1))*(total_files-(i+1))
        print(
            f"🔄 [{i+1}/{total_files}] Processed | "
            f"Elapsed: {elapsed:.1f}s | "
            f"ETA: ~{remaining:.1f}s",
            end='\r'
        )
    
    # 3. Save results
    if processed:
        # Create RDD and convert to DataFrame
        rdd = sc.parallelize(processed)
        df = spark.createDataFrame(rdd, schema=output_schema)
        
        # Write output (ensuring single file)
        temp_dir = os.path.join(OUTPUT_DIR, "temp")
        df.coalesce(1).write.csv(
            temp_dir,
            header=True,
            mode="overwrite"
        )
        
        # Rename the output file
        csv_file = [f for f in os.listdir(temp_dir) if f.endswith('.csv')][0]
        os.rename(
            os.path.join(temp_dir, csv_file),
            os.path.join(OUTPUT_DIR, "parsed_filings.csv")
        )
        os.rmdir(temp_dir)
        
        print(f"\n✅ Success! Processed {len(processed)}/{total_files} files")
        print(f"📄 Output saved to: {os.path.join(OUTPUT_DIR, 'parsed_filings.csv')}")
    else:
        print("\n❌ No files were processed successfully")
    
    sc.stop()