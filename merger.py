import pandas as pd
import os

# Load the data
risk_scores = pd.read_csv(r"C:\Users\Vipin\Desktop\risk_scores.csv")
metadata = pd.read_csv(r"C:\codes\Data_Analytics\sec_data\processing_tracker.csv")

# Print columns for debugging
print("Risk Scores columns:", risk_scores.columns.tolist())
print("Metadata columns:", metadata.columns.tolist())

# Find the path column in metadata (try common alternatives)
path_columns = ['file_path', 'local_path', 'path', 'filename', 'document_path']
metadata_path_col = None

for col in path_columns:
    if col in metadata.columns:
        metadata_path_col = col
        break

if not metadata_path_col:
    raise ValueError("No path column found in metadata. Available columns: " + ", ".join(metadata.columns))

def transform_path(path):
    """Normalize paths and remove 'sec_data_cleaned' segment"""
    if pd.isna(path):
        return path
    path = str(path).replace('\\', '/')  # Normalize slashes
    return path.replace('sec_data/sec_data_cleaned/', 'sec_data/')

# Apply path transformation to risk scores
risk_scores['match_path'] = risk_scores['file_path'].apply(transform_path)

# Verify some matches before merging
print("\nSample path matching verification:")
for i in range(min(3, len(risk_scores))):
    original_path = risk_scores.iloc[i]['file_path']
    transformed = risk_scores.iloc[i]['match_path']
    print(f"Original: {original_path}")
    print(f"Transformed: {transformed}")
    print("---")

# Perform the merge
merged_df = pd.merge(
    risk_scores,
    metadata,
    left_on='match_path',
    right_on=metadata_path_col,
    how='left',
    suffixes=('', '_meta')
)

# Check merge results
print("\nMerge results:")
print(f"Total rows: {len(merged_df)}")
print(f"Rows with matched metadata: {len(merged_df[~merged_df[metadata_path_col + '_meta'].isna()])}")
print(f"Unmatched rows: {len(merged_df[merged_df[metadata_path_col + '_meta'].isna()])}")

# Cleanup and save
merged_df.drop(columns=['match_path'], inplace=True, errors='ignore')
output_path = r"C:\Users\Vipin\Desktop\merged_risk_scores_with_metadata.csv"
merged_df.to_csv(output_path, index=False)

print("\nFinal columns:", merged_df.columns.tolist())
print(f"\nSaved merged data to: {output_path}")