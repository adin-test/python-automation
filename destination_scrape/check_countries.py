import pandas as pd, sys
sys.stdout.reconfigure(encoding='utf-8')
df = pd.read_csv('countries.csv', encoding='latin-1', on_bad_lines='skip')
print(f'Shape: {df.shape}')
print(f'numbeo_col_index filled: {df["numbeo_col_index"].notna().sum()} / {len(df)}')
print(f'affordability_score filled: {df["affordability_score"].notna().sum()} / {len(df)}')
print()
print('Countries WITH Numbeo data:')
filled = df[df['numbeo_col_index'].notna()][['destination','numbeo_col_index','affordability_score']]
print(filled.to_string(index=False))
print()
print('Countries WITHOUT Numbeo data:')
empty = df[df['numbeo_col_index'].isna()][['destination']]
for _, r in empty.iterrows():
    print(' ', r['destination'])
