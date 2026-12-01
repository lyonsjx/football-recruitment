"""Read the completed reference run and export full-precision report evidence in Spark."""
import csv, json, math, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from runtime import session, RUN_DIR, HDFS_BASE
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression

spark = session('ReportStatisticsAndDiagnostics')
spark.sparkContext.setLogLevel('WARN')

def save(df, name):
    rows = df.collect()
    with (RUN_DIR / 'tables' / name).open('w', newline='', encoding='utf-8-sig') as f:
        writer = csv.writer(f); writer.writerow(df.columns); writer.writerows([list(r) for r in rows])
    print('Saved', name, len(rows))

raw = (spark.read.option('header', True).option('inferSchema', True).option('multiLine', True)
       .option('escape', '"').csv(HDFS_BASE + '/raw/source.csv').cache())
n = raw.count()
lookup = {r['column']: r for r in csv.DictReader(Path('/verify/reference/tables/step1_column_audit.csv').open())}
fields = {f.name: f.dataType.simpleString() for f in raw.schema.fields}
audit = []
for start in range(0, len(raw.columns), 8):
    names = raw.columns[start:start + 8]
    expressions = []
    for i, name in enumerate(names):
        expressions += [F.sum(F.when(F.col(name).isNull() | (F.trim(F.col(name).cast('string')) == ''), 1).otherwise(0)).alias(f'm{i}'),
                        F.countDistinct(name).alias(f'd{i}')]
    result = raw.agg(*expressions).first()
    for i, name in enumerate(names):
        source = lookup[name]
        reason = source['reason']
        if name == 'player_slug':
            reason = 'Combined with date of birth to form the analysis ID; slug alone is not unique'
        audit.append((name, fields[name], source['group'], source['used'], reason,
                      int(result[f'm{i}']), round(100 * result[f'm{i}'] / n, 4), int(result[f'd{i}'])))
save(spark.createDataFrame(audit, ['column','spark_type','group','used','reason','missing_rows','pct_missing','distinct_non_null']),
     'report_column_audit.csv')
(RUN_DIR / 'evidence/raw_schema.json').write_text(raw.schema.json())
raw_summary = {'raw_rows': n, 'raw_columns': len(raw.columns),
               'missing_cells': sum(r[5] for r in audit), 'columns_with_missing': sum(r[5] > 0 for r in audit),
               'used_source_columns': sum(r[3] == 'Used' for r in audit),
               'distinct_counts_method': 'Spark countDistinct, exact; not approximate estimates'}
raw.unpersist()

players = spark.table('fc.run.players')
strength = spark.table('fc.run.league_strength').select('league_id', F.col('avg_overall').alias('league_avg_overall'))
reg = (players.join(strength, 'league_id').withColumn('age_sq', F.col('age') * F.col('age'))
       .withColumn('log_value', F.log('value_eur')))
features = ['overall_rating','potential','age','age_sq','league_avg_overall']
data = VectorAssembler(inputCols=features, outputCol='features').transform(reg)
model = LinearRegression(featuresCol='features', labelCol='log_value').fit(data)
model.write().save('file://' + str(RUN_DIR / 'models/age_regression'))
summary = model.summary
coefficients = dict(zip(features + ['intercept'], [float(v) for v in model.coefficients] + [float(model.intercept)]))
evidence = {'mode':'Actual Spark MLlib in-sample explanatory regression; not a forecast validation',
            'n': int(summary.numInstances), 'r_squared': float(summary.r2),
            'rmse_log': float(summary.rootMeanSquaredError), 'coefficients': coefficients,
            'standard_errors': dict(zip(features + ['intercept'], [float(v) for v in summary.coefficientStandardErrors])),
            'p_values': dict(zip(features + ['intercept'], [float(v) for v in summary.pValues]))}
(RUN_DIR / 'evidence/regression_full_precision.json').write_text(json.dumps(evidence, indent=2))
save(model.transform(data).select('player_id','name','age','overall_rating','potential','value_eur','log_value','prediction',
     (F.col('log_value') - F.col('prediction')).alias('residual')).orderBy('player_id'), 'report_regression_predictions.csv')
effects = [(a, 100 * math.expm1(coefficients['age'] + coefficients['age_sq'] * (2*a + 1))) for a in range(17,43)]
save(spark.createDataFrame(effects, ['age','one_year_conditional_change_pct']), 'report_age_effects.csv')

edges = spark.table('fc.run.similarity_edges')
nodes = players.join(strength, 'league_id').where('overall_rating >= 65')
degree = (nodes.select('player_id','name','position_group','overall_rating')
          .join(edges.groupBy('dst').count().withColumnRenamed('count','in_degree'), F.col('player_id') == F.col('dst'), 'left')
          .join(edges.groupBy('src').count().withColumnRenamed('count','out_degree'), F.col('player_id') == F.col('src'), 'left')
          .fillna(0, ['in_degree','out_degree']).drop('src','dst'))
save(degree.orderBy('player_id'), 'report_graph_degrees.csv')
source_schemas = {name: spark.table('fc.run.' + name).schema.jsonValue() for name in
                  ['players','leagues','player_features','valuation','league_strength','valuation_league','similarity_edges','replacement_candidates']}
(RUN_DIR / 'evidence/report_table_schemas.json').write_text(json.dumps(source_schemas, indent=2))
(RUN_DIR / 'evidence/report_statistics.json').write_text(json.dumps({
    **raw_summary, 'spark_version': spark.version, 'spark_master': spark.sparkContext.master,
    'full_league_players': reg.count(), 'graph_players': nodes.count(),
    'reference_run': RUN_DIR.name, 'exports': 'Raw audit, precise regression, conditional age contrasts, graph degrees'}, indent=2))
print('REPORT EVIDENCE COMPLETE', raw_summary, evidence['r_squared'])
spark.stop()
