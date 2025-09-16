#!/bin/bash
# 🧪 Verificar e instalar python3-venv si no está disponible
if ! python3 -m venv --help > /dev/null 2>&1; then
    echo "❌ 'python3-venv' no está instalado. Instalando..."
    sudo apt-get update
    sudo apt-get install -y python3-venv
else
    echo "✅ 'python3-venv' disponible."
fi


if [ ! -d "$VENV_DIR" ]; then
	python3 -m venv venv
else
	echo "✅ Entorno virtual '$VENV_DIR' ya existe."
fi
source venv/bin/activate
pip install -r requirements.txt

python3 versionFuncional.py
