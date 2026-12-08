from pathlib import Path

import duckdb
import plotly.express as px

con = duckdb.connect('data/pipeline.duckdb', read_only=True)

trend = con.sql("""
    SELECT dc.country_name, di.indicator_name, m.year, m.value
    FROM mart_indicator m
    JOIN dim_indicator di USING (indicator_id)
    JOIN dim_country dc USING (country_id)
    ORDER BY 1, 2, 3""").df()

income = con.sql("""
    SELECT income_group_name, indicator_name, year, median_value
    FROM rpt_income_group
    ORDER BY 1, 2, 3""").df()

gaps = con.sql("""
    SELECT dc.country_name, r.indicator_name, r.available_years
    FROM rpt_missing_data r
    JOIN dim_country dc USING (country_id)""").df()

figs = [
    px.line(trend, x='year', y='value', color='country_name',
            facet_col='indicator_name', facet_col_wrap=2, facet_col_spacing=0.12, markers=True,
            title='Indicators by country (gaps = missing data)'),
    px.line(income, x='year', y='median_value', color='income_group_name',
            facet_col='indicator_name', facet_col_wrap=2, facet_col_spacing=0.12, markers=True,
            title='Median by income group'),
    px.density_heatmap(gaps, x='indicator_name', y='country_name', z='available_years',
                       histfunc='sum', text_auto=True, range_color=[0, 7],
                       title='Years with data (7 = complete)'),
]
for f in figs:
    title = f.layout.title.text
    f.update_layout(
        title=dict(text=f'<b>{title}</b>', x=0.5, xanchor='center', font=dict(size=26)),
        font=dict(size=14), height=900 if f is not figs[2] else 600)
for f in figs[:2]:
    f.update_yaxes(matches=None, showticklabels=True)
    f.for_each_annotation(lambda a: a.update(text='<b>' + a.text.split('=')[-1] + '</b>',
                                             font=dict(size=16)))

body = ''.join(f.to_html(full_html=False, include_plotlyjs='cdn' if i == 0 else False)
               for i, f in enumerate(figs))
Path('output').mkdir(exist_ok=True)
Path('output/dashboard.html').write_text(
    f"<html><body style='font-family:sans-serif;max-width:1300px;margin:auto'>"
    f"<h1 style='text-align:center;font-size:40px'>World Bank indicators</h1>{body}</body></html>")
print('wrote output/dashboard.html')
