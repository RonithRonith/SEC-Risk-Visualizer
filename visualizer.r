import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import plotly.express as px
import os

# Configuration
INPUT_CSV = r"C:\codes\Data_Analytics\risk_scores.csv"  # Raw string for Windows paths
OUTPUT_DIR = r"C:\codes\Data_Analytics\visualizations"
os.makedirs(OUTPUT_DIR, exist_ok=True)

# Custom color palette
RISK_COLORS = {
    'Very High': '#ff0000',
    'High': '#ff6b6b',
    'Moderate': '#feca57',
    'Low': '#48dbfb', 
    'Very Low': '#1dd1a1'
}

def load_and_prepare_data():
    """Load and preprocess the risk scores data"""
    df = pd.read_csv(INPUT_CSV)
    
    # Convert dates if needed
    if 'filing_date' in df.columns:
        df['filing_date'] = pd.to_datetime(df['filing_date'])
    
    # Ensure required columns exist
    required_cols = ['ticker', 'risk_score', 'risk_category']
    if not all(col in df.columns for col in required_cols):
        raise ValueError("CSV missing required columns (ticker/risk_score/risk_category)")
    
    return df

def create_histogram(df):
    """Create risk distribution histogram"""
    plt.figure(figsize=(10, 6))
    sns.histplot(
        data=df,
        x='risk_score',
        bins=20,
        hue='risk_category',
        palette=RISK_COLORS,
        kde=True,
        element='step'
    )
    plt.title('Distribution of SEC Filing Risk Scores', pad=20)
    plt.xlabel('Risk Score (1-100)', labelpad=10)
    plt.ylabel('Number of Filings', labelpad=10)
    plt.axvline(
        x=df['risk_score'].mean(),
        color='#341f97',
        linestyle='--',
        label=f'Mean: {df["risk_score"].mean():.1f}'
    )
    plt.legend(title='Risk Level')
    plt.tight_layout()
    plt.savefig(
        os.path.join(OUTPUT_DIR, 'risk_distribution.png'),
        dpi=300,
        bbox_inches='tight'
    )
    plt.close()

def create_top_risky_barplot(df):
    """Create top 10 riskiest companies chart"""
    top_10 = df.groupby('ticker')['risk_score'].mean().nlargest(10)
    
    plt.figure(figsize=(12, 6))
    ax = sns.barplot(
        x=top_10.index,
        y=top_10.values,
        palette='Reds_r'
    )
    plt.title('Top 10 Riskiest Companies by Average Risk Score', pad=20)
    plt.xlabel('Company Ticker', labelpad=10)
    plt.ylabel('Average Risk Score', labelpad=10)
    plt.ylim(0, 100)
    
    # Add value labels
    for p in ax.patches:
        ax.annotate(
            f"{p.get_height():.1f}",
            (p.get_x() + p.get_width() / 2., p.get_height()),
            ha='center',
            va='center',
            xytext=(0, 10),
            textcoords='offset points'
        )
    
    plt.tight_layout()
    plt.savefig(
        os.path.join(OUTPUT_DIR, 'top_risky_companies.png'),
        dpi=300,
        bbox_inches='tight'
    )
    plt.close()

def create_interactive_dashboard(df):
    """Create interactive Plotly dashboard"""
    fig = px.scatter(
        df,
        x='filing_date',
        y='risk_score',
        color='risk_category',
        color_discrete_map=RISK_COLORS,
        hover_data=['ticker', 'form'],
        title='Interactive SEC Risk Score Explorer',
        labels={
            'risk_score': 'Risk Score',
            'filing_date': 'Filing Date',
            'risk_category': 'Risk Level'
        }
    )
    
    fig.update_layout(
        hovermode='closest',
        plot_bgcolor='white',
        height=600,
        xaxis_title='Filing Date',
        yaxis_title='Risk Score',
        legend_title_text='Risk Level'
    )
    
    fig.write_html(
        os.path.join(OUTPUT_DIR, 'interactive_dashboard.html'),
        include_plotlyjs='cdn'
    )

def main():
    print("Starting visualization...")
    
    try:
        # Step 1: Load data
        df = load_and_prepare_data()
        print(f"Loaded {len(df)} records from {INPUT_CSV}")
        
        # Step 2: Create visualizations
        create_histogram(df)
        create_top_risky_barplot(df)
        create_interactive_dashboard(df)
        
        # Step 3: Print summary
        print("\n=== Visualization Summary ===")
        print(f"1. Risk distribution chart saved to: {os.path.join(OUTPUT_DIR, 'risk_distribution.png')}")
        print(f"2. Top risky companies chart saved to: {os.path.join(OUTPUT_DIR, 'top_risky_companies.png')}")
        print(f"3. Interactive dashboard saved to: {os.path.join(OUTPUT_DIR, 'interactive_dashboard.html')}")
        
        print("\nRisk Category Distribution:")
        print(df['risk_category'].value_counts())
        
    except Exception as e:
        print(f"\nError: {str(e)}")
        print("Please ensure:")
        print(f"1. The CSV exists at {INPUT_CSV}")
        print("2. It contains columns: ticker, risk_score, risk_category")
        print("3. The data is properly formatted")

if __name__ == "__main__":
    main()