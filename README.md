# Sistema de Exclusão Mútua Distribuída
# (Ricart–Agrawala + Relógio de Lamport + gRPC)
# Este projeto implementa vários clientes inteligentes que disputam uma seção crítica usando o algoritmo de Ricart–Agrawala com relógios de Lamport, e um servidor de impressão “burro” que só recebe e imprime. A comunicação é via gRPC.
#
# =========================
# README — comandos úteis
# =========================
# 
# 1) Criar e ativar o ambiente virtual
# python -m venv .venv . .\.venv\Scripts\Activate.ps1
#
# 2) Instalar dependencias
# pip install -r requirements.txt
#
# 3) Gerar stubs
# python -m grpc_tools.protoc -Iproto --python_out=src --grpc_python_out=src proto/printing.proto
#
# 4) VSCode: use o "Run and Debug" "Server + 3 Clients (RA)"
#
# ou
#
# 4) Rodar servidor de impressão
# python src/printer_server.py --port 50051
#
# 4.1) Rodar clientes (exemplo terminal)
# python src/client_node.py --id 1 --server localhost:50051 --port 50052 --clients localhost:50052,localhost:50053,localhost:50054
# python src/client_node.py --id 2 --server localhost:50051 --port 50053 --clients localhost:50052,localhost:50053,localhost:50054
# python src/client_node.py --id 3 --server localhost:50051 --port 50054 --clients localhost:50052,localhost:50053,localhost:50054