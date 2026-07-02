import os
import yaml
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
import pyspark.sql.types as T

class ContractValidator:
    def __init__(self, contract_path: str):
        with open(contract_path, 'r') as file:
            self.contract = yaml.safe_load(file)
            
    def get_spark_schema(self) -> StructType:
        """Generate Spark-schema based on YAML contract"""
        type_mapping = {
            "string": StringType(),
            "integer": IntegerType()
        }
        fields = []
        for col_name, meta in self.contract["columns"].items():
            spark_type = type_mapping.get(meta["type"], T.StringType())
            fields.append(T.StructField(col_name, spark_type, meta.get("nullable", True)))
        return T.StructType(fields)

    def validate(self, df):
        """Checks business quality rules (Quality Rules)"""
        rules = self.contract.get("quality_rules", {})
        if not rules:
            return df, df.filter("false") # if no rules, all data is valid
            
        # Combine all SQL-rules with AND
        combined_rules = " AND ".join([f"({expr})" for expr in rules.values()])
        
        # Add a validity check flag
        processed_df = df.withColumn("_is_valid", F.expr(combined_rules))
        
        valid_df = processed_df.filter("_is_valid == true").drop("_is_valid")
        quarantine_df = processed_df.filter("_is_valid == false or _is_valid IS NULL")
        
        return valid_df, quarantine_df

def run_pipeline(input_path: str, target_table: str, contract_path: str):
    """main function, which be called in Databricks Notebook"""
    spark = SparkSession.builder.getOrCreate()
    
    validator = ContractValidator(contract_path)
    schema = validator.get_spark_schema()
    
    # 1. read input raw data
    raw_df = spark.read.schema(schema).json(input_path)
    
    # 2. validation with contract
    valid_df, quarantine_df = validator.validate(raw_df)
    
    # 3. Writing valid data
    valid_df.write.format("delta").mode("append").saveAsTable(target_table)
    
    # 4. Writing invalid data in quarantine
    quarantine_table = f"{target_table}_quarantine"
    quarantine_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(quarantine_table)
    
    print(f"Pipeline completed. Data written to {target_table} and {quarantine_table}")