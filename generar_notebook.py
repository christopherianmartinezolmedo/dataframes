"""Genera dataframes.ipynb con todos los ejercicios (se ejecuta despues con nbconvert)."""
import nbformat as nbf

nb = nbf.v4.new_notebook()
C = []
md = lambda s: C.append(nbf.v4.new_markdown_cell(s))
code = lambda s: C.append(nbf.v4.new_code_cell(s))

md("# Práctica: DataFrames en Spark\nMateria: Manejo masivo de datos · Grupo IDIA 222 · Martínez Olmedo Christopher Ian")

code('''from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window

spark = (SparkSession.builder.master("local[4]").appName("DataFrames-Practica")
         .config("spark.ui.enabled", "true").config("spark.ui.port", "4040")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)''')

md("## Checkpoint 1: empleados")
code('''emp = spark.createDataFrame([("Ana", 25000, "Venta"), ("Luis", 32000, "IT")], ["nombre", "salario", "departamento"])
emp.select("nombre", (col("salario") * 1.10).alias("salario_futuro")).show()
emp.filter((col("departamento") == "Venta") & (col("salario") < 30000)).show()''')

md("## Ejercicio 1: Creación y exploración")
code('''datos = [("Ana", 28, "Ventas", 35000), ("Juan", 35, "IT", 45000), ("María", 42, "IT", 55000),
         ("Pedro", 31, "Ventas", 38000), ("Laura", 29, "Marketing", 40000)]
df = spark.createDataFrame(datos, ["nombre", "edad", "departamento", "salario"])
df.printSchema()
df.show(3)
print("Total empleados:", df.count())''')

md("## Ejercicio 2: Filtrado")
code('''print("1. IT con salario > 40000"); df.filter((col("departamento") == "IT") & (col("salario") > 40000)).show()
print("2. Ventas o Marketing"); df.filter((col("departamento") == "Ventas") | (col("departamento") == "Marketing")).show()
print("3. No son de IT"); df.filter(~(col("departamento") == "IT")).show()
print("4. Entre 30 y 40 años"); df.filter((col("edad") >= 30) & (col("edad") <= 40)).show()''')

md("## Ejercicio 3: Manipulación de columnas")
code('''df3 = (df.withColumn("salario_en_5_años", col("salario") + (col("salario") * 0.05 * 5))
         .withColumnRenamed("nombre", "empleado"))
df3.show()''')

md("## Ejercicio 4: Agregaciones")
code('''print("1. Promedio por departamento")
df.groupBy("departamento").agg(avg("salario").alias("salario_promedio")).show()
print("2. Máximo y mínimo")
df.groupBy("departamento").agg(max("salario").alias("maximo"), min("salario").alias("minimo")).show()
print("3. Empleados por departamento")
df.groupBy("departamento").count().show()
print("4. Gasto total ordenado")
df.groupBy("departamento").agg(sum("salario").alias("gasto_total")).orderBy(desc("gasto_total")).show()
print("Checkpoint 2: salario medio y número de empleados")
df.groupBy("departamento").agg(avg("salario").alias("salario_medio"), count("*").alias("empleados")).show()''')

md("## Ejercicio 5: Window Functions\n(Incluye el Checkpoint 3: ventana particionada por departamento.)")
code('''ventas = spark.createDataFrame([("Enero", "ProdA", 100), ("Enero", "ProdB", 150), ("Febrero", "ProdA", 120)],
                               ["mes", "producto", "ventas"])
w = Window.partitionBy("mes").orderBy(col("ventas").desc())
ventas.withColumn("ranking", rank().over(w)).show()

# Checkpoint 3: ranking de salario dentro de cada departamento
w2 = Window.partitionBy("departamento").orderBy(col("salario").desc())
df.withColumn("ranking_salario", rank().over(w2)).show()''')

md("## Ejercicio 6: Joins (Checkpoint 4: LEFT JOIN)")
code('''personas = spark.createDataFrame([("Ana", 1), ("Luis", 2), ("Marta", 3)], ["Nombre", "DepID"])
deps = spark.createDataFrame([(1, "IT"), (2, "HR")], ["DepID", "NombreDep"])
personas.join(deps, "DepID", "left").show()
print("Marta no tiene departamento en DF2, por eso NombreDep sale null.")''')

md("## Ejercicio 7: SQL puro")
code('''df.createOrReplaceTempView("empleados")
spark.sql("SELECT * FROM empleados WHERE departamento = 'IT' AND salario > 40000").show()''')

md("## Ejercicio 8: Funciones de string")
code('''nombres = spark.createDataFrame([(" Juan ", "García"), ("Ana", " Pérez ")], ["nombre", "apellido"])
(nombres.withColumn("nombre", trim("nombre")).withColumn("apellido", trim("apellido"))
        .withColumn("Nombre_Completo", concat_ws(" ", "nombre", "apellido")).show())''')

md("## Proyecto: Análisis de ventas (`pdi_sales.csv`)")
md("**Paso 1.** Carga del CSV con separador `;`.")
code('''ventas_df = spark.read.csv("DATOS/pdi_sales.csv", header=True, inferSchema=True, sep=";")''')
md("**Paso 2.** Esquema y número de filas.")
code('''ventas_df.printSchema()
print("Filas:", ventas_df.count())
ventas_df.show(5)''')
md("**Paso 3.** Ingresos totales por país, de mayor a menor. (Se aplica `trim` a `Country` porque el CSV trae espacios sobrantes.)")
code('''ventas_df = ventas_df.withColumn("Country", trim(col("Country"))).withColumn("Zip", trim(col("Zip")))
(ventas_df.groupBy("Country").agg(round(sum("Revenue"), 2).alias("ingresos_totales"))
          .orderBy(desc("ingresos_totales")).show())''')
md("**Paso 4.** Ventas de Alemania con más de 1 unidad.")
code('''alemania = ventas_df.filter((col("Country") == "Germany") & (col("Units") > 1))
print("Filas:", alemania.count())
alemania.show(10)''')
md("**Paso 5.** Código postal con más ventas (filas) en Alemania.")
code('''(ventas_df.filter(col("Country") == "Germany").groupBy("Zip").count()
          .orderBy(desc("count")).show(5))''')
md("**Paso 6.** Clasificación de la venta: Alta si Revenue > 500, si no Normal.")
code('''clas = ventas_df.withColumn("Clasificacion", when(col("Revenue") > 500, "Alta").otherwise("Normal"))
clas.select("ProductID", "Revenue", "Clasificacion").show(10)
clas.groupBy("Clasificacion").count().show()''')
md("**Paso 7 (bonus).** Media de ingresos por año (la fecha viene como texto `M/D/AAAA`).")
code('''(ventas_df.withColumn("Anio", year(to_date("Date", "M/d/yyyy")))
          .groupBy("Anio").agg(round(avg("Revenue"), 2).alias("ingreso_medio"))
          .orderBy("Anio").show(30))''')

md("## Plan de ejecución (explain)")
code('''ventas_df.filter(col("Country") == "Germany").select("ProductID", "Revenue").explain()''')

md("## Spark UI\nEl notebook deja la sesión abierta; la interfaz se consulta en http://localhost:4040 (pestañas Jobs, Stages, SQL).")
code('''# NO se hace spark.stop() para que la UI siga disponible si se corre el notebook de forma interactiva.
print(spark.sparkContext.uiWebUrl)''')

nb["cells"] = C
nb.metadata["kernelspec"] = {"name": "python3", "display_name": "Python 3", "language": "python"}
nbf.write(nb, "dataframes.ipynb")
print("ok")
