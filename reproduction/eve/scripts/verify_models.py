"""Ensure saved fitted models can regenerate every exported training assignment."""
import json
from pyspark.sql import functions as F
from pyspark.ml.feature import StandardScalerModel, VectorAssembler
from pyspark.ml.clustering import KMeansModel
from runtime import session, MODE, RUN_DIR

spark = session('VerifySavedModels')
spark.sparkContext.setLogLevel('WARN')
meta = json.loads((RUN_DIR / 'evidence/clustering.json').read_text())
skills = meta['features'][:-2]
df = spark.table('fc.run.players').withColumn('skill_mean', sum(F.col(c) for c in skills) / len(skills))
for c in skills:
    df = df.withColumn(c + '_c', F.col(c) - F.col('skill_mean'))
features = [c + '_c' for c in skills] + ['height_cm', 'weight_kg']
checks = []
for choice in meta['choices']:
    group = choice['position_group']
    scaler = StandardScalerModel.load('file://' + str(RUN_DIR / 'models' / group / 'scaler'))
    vec = scaler.transform(VectorAssembler(inputCols=features, outputCol='raw_features').transform(
        df.where(F.col('position_group') == group)))
    row = {'group': group, 'scaler_reloaded': True, 'rows': vec.count()}
    if MODE in ('train', 'reproduce'):
        model = KMeansModel.load('file://' + str(RUN_DIR / 'models' / group / ('kmeans_k' + str(choice['selected_k']))))
        mismatch = (model.transform(vec).where(
            F.concat(F.lit(group + '-'), (F.col('prediction') + 1).cast('string')) != F.col('archetype')).count())
        assert mismatch == 0
        row.update(assignment_mismatches=mismatch, kmeans_reloaded=True)
    checks.append(row)
(RUN_DIR / 'evidence/model_reload.json').write_text(json.dumps(checks, indent=2))
print('Saved models successfully reloaded:', checks)
spark.stop()
