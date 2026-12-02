#!/bin/bash
# Levanta Spark con la UI en http://localhost:4040 (contenedor en segundo plano)
cd "$(dirname "$0")"
docker rm -f dataframes-ui >/dev/null 2>&1
docker run -d --name dataframes-ui -p 4040:4040 -v "$PWD":/work dataframes-spark python spark_ui.py
echo "Abre http://localhost:4040 en ~30 s. Para apagar: docker rm -f dataframes-ui"
