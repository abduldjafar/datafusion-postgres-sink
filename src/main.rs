use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::context::TaskContext;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::datasource::sink::DataSink;
use async_trait::async_trait;
use datafusion::physical_plan::DisplayAs;
use datafusion::physical_plan::DisplayFormatType;
use futures::StreamExt;
use sqlx::{Postgres, Pool, Row, QueryBuilder};
use std::fmt;
use std::fmt::Debug;
use std::sync::Arc;
use std::any::Any;

#[derive(Debug, Clone)]
pub struct PostgresSinkOptions {
    pub batch_size: usize,
    pub create_table_if_not_exists: bool,
    pub truncate_before_insert: bool,
    pub on_conflict: OnConflict,
    pub connection_timeout_secs: u64,
    pub schema_name: Option<String>,
}

impl Default for PostgresSinkOptions {
    fn default() -> Self {
        Self {
            batch_size: 1000,
            create_table_if_not_exists: true,
            truncate_before_insert: false,
            on_conflict: OnConflict::Error,
            connection_timeout_secs: 30,
            schema_name: None,
        }
    }
}

#[derive(Debug, Clone)]
pub enum OnConflict {
    Error,
    DoNothing,
    Update {
        constraint_columns: Vec<String>,
        update_columns: Vec<String>,
    },
}

#[derive(Debug)]
pub struct PostgresDataSink {
    pool: Pool<Postgres>,
    table_name: String,
    database_name: String,
    schema_name: String,
    options: PostgresSinkOptions,
    target_schema: Option<SchemaRef>, // Store the target schema
}

impl PostgresDataSink {
    pub async fn new(
        connection_string: &str,
        table_name: String,
        options: Option<PostgresSinkOptions>,
    ) -> Result<Self> {
        let pool = Pool::connect(connection_string)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let database_name = Self::extract_database_name(connection_string)?;
        let opts = options.unwrap_or_default();
        let schema_name = opts.schema_name.clone().unwrap_or_else(|| "public".to_string());

        Ok(Self {
            pool,
            table_name,
            database_name,
            schema_name,
            options: opts,
            target_schema: None, // Will be set when first batch arrives
        })
    }

    pub fn with_schema(mut self, schema: SchemaRef) -> Self {
        self.target_schema = Some(schema);
        self
    }

    fn extract_database_name(connection_string: &str) -> Result<String> {
        let url = url::Url::parse(connection_string)
            .map_err(|e| DataFusionError::Plan(format!("Invalid connection string: {}", e)))?;
        
        let path = url.path().trim_start_matches('/');
        if path.is_empty() {
            return Err(DataFusionError::Plan("Database name not found in connection string".to_string()));
        }
        
        Ok(path.to_string())
    }

    async fn table_exists(&self) -> Result<bool> {
        let query = r#"
            SELECT COUNT(*) as count 
            FROM information_schema.tables 
            WHERE table_catalog = $1 
            AND table_schema = $2 
            AND table_name = $3
        "#;
        
        let row = sqlx::query(query)
            .bind(&self.database_name)
            .bind(&self.schema_name)
            .bind(&self.table_name)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            
        let count: i64 = row.get("count");
        Ok(count > 0)
    }

    async fn create_table_from_schema(&self, schema: &Schema) -> Result<()> {
        let mut column_definitions = Vec::new();
        let mut primary_key_candidates = Vec::new();
        
        for field in schema.fields() {
            let postgres_type = self.arrow_to_postgres_type(field.data_type())?;
            let nullable = if field.is_nullable() { "" } else { " NOT NULL" };
            
            if !field.is_nullable() && matches!(field.data_type(), DataType::Int32 | DataType::Int64) {
                primary_key_candidates.push(field.name().clone());
            }
            
            column_definitions.push(format!(
                "\"{}\" {}{}", 
                field.name(), 
                postgres_type, 
                nullable
            ));
        }
        
        if let Some(pk_col) = primary_key_candidates.first() {
            if pk_col.to_lowercase().contains("id") {
                column_definitions.push(format!("PRIMARY KEY (\"{}\")", pk_col));
            }
        }
        
        let full_table_name = format!("\"{}\".\"{}\"", self.schema_name, self.table_name);
        let create_table_sql = format!(
            "CREATE TABLE {} (\n  {}\n)",
            full_table_name,
            column_definitions.join(",\n  ")
        );
        
        println!("Creating table with SQL: {}", create_table_sql);
        
        sqlx::query(&create_table_sql)
            .execute(&self.pool)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            
        Ok(())
    }

    fn arrow_to_postgres_type(&self, data_type: &DataType) -> Result<&'static str> {
        match data_type {
            DataType::Boolean => Ok("BOOLEAN"),
            DataType::Int8 => Ok("SMALLINT"),
            DataType::Int16 => Ok("SMALLINT"),
            DataType::Int32 => Ok("INTEGER"),
            DataType::Int64 => Ok("BIGINT"),
            DataType::UInt8 => Ok("SMALLINT"),
            DataType::UInt16 => Ok("INTEGER"),
            DataType::UInt32 => Ok("BIGINT"),
            DataType::UInt64 => Ok("NUMERIC(20,0)"),
            DataType::Float16 => Ok("REAL"),
            DataType::Float32 => Ok("REAL"),
            DataType::Float64 => Ok("DOUBLE PRECISION"),
            DataType::Utf8 => Ok("TEXT"),
            DataType::LargeUtf8 => Ok("TEXT"),
            DataType::Binary => Ok("BYTEA"),
            DataType::LargeBinary => Ok("BYTEA"),
            DataType::Date32 => Ok("DATE"),
            DataType::Date64 => Ok("DATE"),
            DataType::Time32(_) => Ok("TIME"),
            DataType::Time64(_) => Ok("TIME"),
            DataType::Timestamp(_, None) => Ok("TIMESTAMP"),
            DataType::Timestamp(_, Some(_)) => Ok("TIMESTAMPTZ"),
            DataType::Decimal128(_, _) => Ok("NUMERIC(20,6)"),
            DataType::List(_) => Ok("JSONB"),
            DataType::Struct(_) => Ok("JSONB"),
            DataType::Map(_, _) => Ok("JSONB"),
            _ => Err(DataFusionError::Plan(format!(
                "Unsupported Arrow data type for PostgreSQL: {:?}",
                data_type
            ))),
        }
    }

    async fn write_batch(&self, batch: &RecordBatch) -> Result<u64> {
        if batch.num_rows() == 0 {
            return Ok(0);
        }

        let mut conn = self.pool.acquire()
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let columns: Vec<String> = batch.schema().fields()
            .iter()
            .map(|f| format!("\"{}\"", f.name()))
            .collect();

        let full_table_name = format!("\"{}\".\"{}\"", self.schema_name, self.table_name);
        
        let mut total_rows = 0u64;

        // Process in chunks
        for chunk_start in (0..batch.num_rows()).step_by(self.options.batch_size) {
            let chunk_end = (chunk_start + self.options.batch_size).min(batch.num_rows());
            let chunk_size = chunk_end - chunk_start;

            // Use QueryBuilder for newer SQLx versions
            let mut query_builder = QueryBuilder::new(format!(
                "INSERT INTO {} ({})",
                full_table_name,
                columns.join(", ")
            ));

            query_builder.push_values(chunk_start..chunk_end, |mut b, row_idx| {
                for col_idx in 0..batch.num_columns() {
                    let array = batch.column(col_idx);
                    let value = self.extract_value_for_binding(array, row_idx);
                    
                    match value {
                        Ok(PostgresValue::Null) => { b.push_bind(None::<String>); },
                        Ok(PostgresValue::Bool(v)) => { b.push_bind(v); },
                        Ok(PostgresValue::SmallInt(v)) => { b.push_bind(v); },
                        Ok(PostgresValue::Int(v)) => { b.push_bind(v); },
                        Ok(PostgresValue::BigInt(v)) => { b.push_bind(v); },
                        Ok(PostgresValue::Real(v)) => { b.push_bind(v); },
                        Ok(PostgresValue::DoublePrecision(v)) => { b.push_bind(v); },
                        Ok(PostgresValue::Text(v)) => { b.push_bind(v); },
                        Ok(PostgresValue::Bytea(v)) => { b.push_bind(v); },
                        Ok(PostgresValue::Date(v)) => { b.push_bind(v); },
                        Ok(PostgresValue::Timestamp(v)) => { b.push_bind(v); },
                        Ok(PostgresValue::Jsonb(v)) => { 
                            let json_value: serde_json::Value = serde_json::from_str(&v)
                                .unwrap_or(serde_json::Value::String(v));
                            b.push_bind(json_value);
                        },
                        Err(_) => { b.push_bind(None::<String>); },
                    }
                }
            });

            // Add ON CONFLICT clause if needed
            match &self.options.on_conflict {
                OnConflict::DoNothing => {
                    query_builder.push(" ON CONFLICT DO NOTHING");
                }
                OnConflict::Update { constraint_columns, update_columns } => {
                    let constraint = constraint_columns.iter()
                        .map(|col| format!("\"{}\"", col))
                        .collect::<Vec<_>>()
                        .join(", ");
                    
                    query_builder.push(format!(" ON CONFLICT ({}) DO UPDATE SET ", constraint));
                    
                    for (i, col) in update_columns.iter().enumerate() {
                        if i > 0 {
                            query_builder.push(", ");
                        }
                        query_builder.push(format!("\"{}\" = EXCLUDED.\"{}\"", col, col));
                    }
                }
                OnConflict::Error => {
                    // No additional clause needed
                }
            }

            let query = query_builder.build();
            query.execute(&mut *conn)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

            total_rows += chunk_size as u64;
        }

        Ok(total_rows)
    }

    fn extract_value_for_binding(&self, array: &dyn Array, row_idx: usize) -> Result<PostgresValue> {
        if array.is_null(row_idx) {
            return Ok(PostgresValue::Null);
        }

        match array.data_type() {
            DataType::Boolean => {
                let arr = array.as_any().downcast_ref::<BooleanArray>().unwrap();
                Ok(PostgresValue::Bool(arr.value(row_idx)))
            }
            DataType::Int8 => {
                let arr = array.as_any().downcast_ref::<Int8Array>().unwrap();
                Ok(PostgresValue::SmallInt(arr.value(row_idx) as i16))
            }
            DataType::Int16 => {
                let arr = array.as_any().downcast_ref::<Int16Array>().unwrap();
                Ok(PostgresValue::SmallInt(arr.value(row_idx)))
            }
            DataType::Int32 => {
                let arr = array.as_any().downcast_ref::<Int32Array>().unwrap();
                Ok(PostgresValue::Int(arr.value(row_idx)))
            }
            DataType::Int64 => {
                let arr = array.as_any().downcast_ref::<Int64Array>().unwrap();
                Ok(PostgresValue::BigInt(arr.value(row_idx)))
            }
            DataType::UInt8 => {
                let arr = array.as_any().downcast_ref::<UInt8Array>().unwrap();
                Ok(PostgresValue::SmallInt(arr.value(row_idx) as i16))
            }
            DataType::UInt16 => {
                let arr = array.as_any().downcast_ref::<UInt16Array>().unwrap();
                Ok(PostgresValue::Int(arr.value(row_idx) as i32))
            }
            DataType::UInt32 => {
                let arr = array.as_any().downcast_ref::<UInt32Array>().unwrap();
                Ok(PostgresValue::BigInt(arr.value(row_idx) as i64))
            }
            DataType::UInt64 => {
                let arr = array.as_any().downcast_ref::<UInt64Array>().unwrap();
                Ok(PostgresValue::BigInt(arr.value(row_idx) as i64))
            }
            DataType::Float32 => {
                let arr = array.as_any().downcast_ref::<Float32Array>().unwrap();
                Ok(PostgresValue::Real(arr.value(row_idx)))
            }
            DataType::Float64 => {
                let arr = array.as_any().downcast_ref::<Float64Array>().unwrap();
                Ok(PostgresValue::DoublePrecision(arr.value(row_idx)))
            }
            DataType::Utf8 => {
                let arr = array.as_any().downcast_ref::<StringArray>().unwrap();
                Ok(PostgresValue::Text(arr.value(row_idx).to_string()))
            }
            DataType::LargeUtf8 => {
                let arr = array.as_any().downcast_ref::<LargeStringArray>().unwrap();
                Ok(PostgresValue::Text(arr.value(row_idx).to_string()))
            }
            DataType::Binary => {
                let arr = array.as_any().downcast_ref::<BinaryArray>().unwrap();
                Ok(PostgresValue::Bytea(arr.value(row_idx).to_vec()))
            }
            DataType::Date32 => {
                let arr = array.as_any().downcast_ref::<Date32Array>().unwrap();
                let days = arr.value(row_idx);
                let date = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
                    .unwrap()
                    .checked_add_signed(chrono::Duration::days(days as i64))
                    .ok_or_else(|| DataFusionError::Plan("Invalid date".to_string()))?;
                Ok(PostgresValue::Date(date))
            }
            DataType::Timestamp(_, _) => {
                let arr = array.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
                let nanos = arr.value(row_idx);
                let datetime = chrono::DateTime::from_timestamp(
                    nanos / 1_000_000_000, 
                    (nanos % 1_000_000_000) as u32
                );
                match datetime {
                    Some(dt) => Ok(PostgresValue::Timestamp(dt.naive_utc())),
                    None => Ok(PostgresValue::Null),
                }
            }
            DataType::List(_) | DataType::Struct(_) | DataType::Map(_, _) => {
                // For complex types, serialize to JSON
                let json_str = serde_json::to_string(&format!("{:?}", array))
                    .unwrap_or_else(|_| "{}".to_string());
                Ok(PostgresValue::Jsonb(json_str))
            }
            _ => Err(DataFusionError::Plan(format!(
                "Unsupported data type for PostgreSQL: {:?}",
                array.data_type()
            ))),
        }
    }
}

// Simplified enum for PostgreSQL values
#[derive(Debug, Clone)]
pub enum PostgresValue {
    Null,
    Bool(bool),
    SmallInt(i16),
    Int(i32),
    BigInt(i64),
    Real(f32),
    DoublePrecision(f64),
    Text(String),
    Bytea(Vec<u8>),
    Date(chrono::NaiveDate),
    Timestamp(chrono::NaiveDateTime),
    Jsonb(String),
}

impl DisplayAs for PostgresDataSink {
    /// Formats the execution plan for display in query plans
    /// 
    /// # Arguments
    /// * `_t` - Display format type (unused in this simple implementation)
    /// * `f` - Formatter to write the display representation
    /// 
    /// # Returns
    /// * `std::fmt::Result` - Success or formatting error
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> std::fmt::Result {
        write!(f, "HttpExec")
    }
}


#[async_trait]
impl DataSink for PostgresDataSink {
    // Required method: Return as Any for downcasting
    fn as_any(&self) -> &dyn Any {
        self
    }

    // Required method: Return the schema if available
    fn schema(&self) -> &SchemaRef {
        self.target_schema.as_ref().unwrap()
    }

    async fn write_all(
        &self,
        mut data: SendableRecordBatchStream,
        _context: &Arc<TaskContext>,
    ) -> Result<u64> {
        let first_batch = match data.next().await {
            Some(batch_result) => batch_result?,
            None => return Ok(0),
        };

        // Store the schema from the first batch if we don't have one
        let schema_ref = Arc::new(first_batch.schema().as_ref().clone());
        
        if self.options.create_table_if_not_exists {
            if !self.table_exists().await? {
                println!("Table {}.{} doesn't exist, creating...", self.schema_name, self.table_name);
                self.create_table_from_schema(&schema_ref).await?;
            }
        }

        if self.options.truncate_before_insert {
            let truncate_sql = format!("TRUNCATE TABLE \"{}\".\"{}\"", self.schema_name, self.table_name);
            sqlx::query(&truncate_sql)
                .execute(&self.pool)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        }

        let mut total_rows = self.write_batch(&first_batch).await?;

        while let Some(batch_result) = data.next().await {
            let batch = batch_result?;
            total_rows += self.write_batch(&batch).await?;
        }

        Ok(total_rows)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        None
    }
}

// Usage example
pub async fn example_usage() -> Result<()> {
    use datafusion::prelude::*;

    let ctx = SessionContext::new();
    
    ctx.register_csv("orders", "orders.csv", CsvReadOptions::new()).await?;
    
    let sink_options = PostgresSinkOptions {
        batch_size: 2000,
        create_table_if_not_exists: true,
        truncate_before_insert: false,
        on_conflict: OnConflict::DoNothing,
        connection_timeout_secs: 30,
        schema_name: Some("public".to_string()),
    };
    
    let postgres_sink = Arc::new(
        PostgresDataSink::new(
            "postgresql://poatgres:poatgres@localhost:5432/employee_activity",
            "processed_orders".to_string(),
            Some(sink_options),
        ).await?
    );
    
    let df = ctx.sql("
        SELECT 
            order_id,
            customer_id, 
            total_amount * 1.1 as total_amount,
            order_date
        FROM orders 
        WHERE order_date >= '2024-01-01'
    ").await?;
    
    let stream = df.execute_stream().await?;
    let task_context = Arc::new(TaskContext::default());
    
    let rows_written = postgres_sink.write_all(stream, &task_context).await?;
    println!("Successfully wrote {} rows to PostgreSQL table analytics.processed_orders", rows_written);
    
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    example_usage().await
}