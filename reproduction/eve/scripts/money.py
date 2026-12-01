"""Source euros to exact decimal euros, before integer storage."""
from pyspark.sql import functions as F


def euro_amount(column):
    text = F.trim(column)
    pattern = r'^€?([0-9]+(?:\.[0-9]{1,6})?)([MK]?)$'
    amount = F.regexp_extract(text, pattern, 1).cast('decimal(24,6)')
    suffix = F.regexp_extract(text, pattern, 2)
    multiplier = F.when(suffix == 'M', F.lit(1000000)).when(suffix == 'K', F.lit(1000)).otherwise(F.lit(1))
    return F.when(text.rlike(pattern), amount * multiplier)
