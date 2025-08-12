import os
import re
import csv
import time
from pyspark import SparkContext
from pyspark.sql import SparkSession

def process_file(file_info, total_files, start_time):
    """Process a single SEC filing and return parsed data"""
    idx, (ticker, form_type, filing_date, file_path) = file_info
    
    # Progress update every 10 files or last file
    if idx % 10 == 0 or idx == total_files - 1:
        elapsed = time.time() - start_time
        print(f"🔄 Processed {idx+1}/{total_files} | Elapsed: {elapsed:.1f}s", end='\r')
    
    try:
        with open(file_path, 'r', encoding='utf-8', errors='ignore') as f:
            content = f.read()
        
        # Clean the content
        clean_text = re.sub(r'<[^>]+>', ' ', content)  # Remove HTML tags
        clean_text = re.sub(r'\s+', ' ', clean_text).strip()  # Normalize whitespace
        
        # Extract risk factors section for 10-K filings
        risk_factors = ""
        if form_type == "10-K":
            match = re.search(
                r'(?i)item\s*1a[.\s]*risk\s*factors(.*?)item\s*1b',
                clean_text,
                re.DOTALL
            )
            if match:
                risk_factors = match.group(1).strip()
        
        return {
            'ticker': ticker,
            'form': form_type,
            'filing_date': filing_date,
            'file_path': file_path,
            'cleaned_text': clean_text,
            'risk_factors': risk_factors
        }
    
    except Exception as e:
        print(f"\n⚠️ Error processing {file_path}: {str(e)}")
        return None

def main():
    # Configuration
    INPUT_DIR = "C:/codes/Data_Analytics/sec_data"
    OUTPUT_CSV = "C:/codes/Data_Analytics/sec_data/parsed_filings.csv"
    
    # Create output directory if needed
    os.makedirs(os.path.dirname(OUTPUT_CSV), exist_ok=True)

    # Initialize Spark
    sc = SparkContext("local[*]", "SEC_Filing_Parser")
    spark = SparkSession(sc)

    try:
        print("🔍 Scanning for SEC filings...")
        
        # 1. Discover all SEC filings
        file_records = []
        for root, dirs, files in os.walk(INPUT_DIR):
            for filename in files:
                if filename.endswith('.txt'):
                    path = os.path.join(root, filename)
                    parts = path.split(os.sep)
                    file_records.append((
                        parts[-3],  # ticker (e.g., 'AAPL')
                        parts[-2],  # form type (e.g., '10-K')
                        filename.split('_')[-1].replace('.txt', ''),  # filing date
                        path  # full file path
                    ))
        
        total_files = len(file_records)
        if total_files == 0:
            print("❌ No SEC filings found in the specified directory")
            return
        
        print(f"📂 Found {total_files} filings to process")
        print("⏳ Starting processing...")
        start_time = time.time()

        # 2. Process files in parallel with Spark
        # Add index to each file for progress tracking
        indexed_files = [(idx, record) for idx, record in enumerate(file_records)]
        
        # Create RDD and process files
        rdd = sc.parallelize(indexed_files, min(total_files, 8))  # Use up to 8 partitions
        processed_data = rdd.map(lambda x: process_file(x, total_files, start_time)) \
                          .filter(lambda x: x is not None) \
                          .collect()

        # 3. Save results to CSV
        if processed_data:
            print("\n💾 Saving results to CSV...")
            with open(OUTPUT_CSV, 'w', newline='', encoding='utf-8') as csvfile:
                fieldnames = ['ticker', 'form', 'filing_date', 'file_path', 'cleaned_text', 'risk_factors']
                writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(processed_data)
            
            # Print summary
            success_count = len(processed_data)
            elapsed = time.time() - start_time
            print(f"\n✅ Successfully processed {success_count}/{total_files} filings")
            print(f"📄 Output saved to: {OUTPUT_CSV}")
            print(f"⏱️  Total time: {elapsed:.2f} seconds")
            print(f"📊 Success rate: {(success_count/total_files)*100:.1f}%")
        else:
            print("\n❌ No files were processed successfully")

    except Exception as e:
        print(f"\n💥 Fatal error: {str(e)}")
    finally:
        sc.stop()
        print("🏁 Processing complete")

if __name__ == "__main__":
    main()