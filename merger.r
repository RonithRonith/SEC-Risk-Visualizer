import pandas as pd

# Load both CSV files
risk_scores = pd.read_csv(r"C:\Users\Vipin\Desktop\risk_scores.csv")
metadata = pd.read_csv(r"C:\codes\Data_Analytics\sec_data\processing_tracker.csv")

# Create matching key by stripping 'sec_data_cleaned' from risk_scores paths
risk_scores['match_path'] = risk_scores['local_path'].str.replace('sec_data_cleaned', '')

# Merge the dataframes
merged_df = pd.merge(
    risk_scores,
    metadata,
    left_on='match_path',
    right_on='local_path',
    how='left'  # use 'inner' if you only want matches
)

# Drop the temporary column if needed
merged_df = merged_df.drop(columns=['match_path'])

# Save the merged dataframe
merged_df.to_csv(r"C:\Users\Vipin\Desktop\merged_risk_scores_with_metadata.csv", index=False)