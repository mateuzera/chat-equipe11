import asyncio
import json
import statistics
import sys
import time
import uuid
import websockets

NUM_CLIENTES = 30
MSGS_POR_CLIENTE = 5


async def rodar_teste_carga(portas: list[str]):
    run_id = uuid.uuid4().hex[:6]
    total_esperado_envio = NUM_CLIENTES * MSGS_POR_CLIENTE
    total_esperado_entregas = total_esperado_envio * NUM_CLIENTES

    tempos_envio: dict[str, float] = {}
    latencias_ms: list[float] = []
    erros_conexao = 0
    conectados_count = 0
    entregas_recebidas = 0
    todos_conectados = asyncio.Event()
    todas_entregas_ok = asyncio.Event()

    async def cliente_bot(bot_id: int):
        nonlocal erros_conexao, conectados_count, entregas_recebidas
        porta = portas[bot_id % len(portas)]
        usuario = f"Bot_{bot_id:02d}"
        uri = f"ws://localhost:{porta}/ws?usuario={usuario}"

        try:
            async with websockets.connect(uri) as ws:
                async def receptor():
                    nonlocal entregas_recebidas
                    async for raw in ws:
                        pacote = json.loads(raw)
                        if pacote.get("evento") == "nova_mensagem":
                            texto = pacote["dados"].get("texto", "")
                            if texto in tempos_envio:
                                latencia = (time.perf_counter() - tempos_envio[texto]) * 1000
                                latencias_ms.append(latencia)
                                entregas_recebidas += 1
                                if entregas_recebidas >= total_esperado_entregas:
                                    todas_entregas_ok.set()

                # Consome eventos iniciais (historico e lista_usuarios) antes de iniciar carga
                await ws.recv()
                await ws.recv()
                task_recv = asyncio.create_task(receptor())

                conectados_count += 1
                if conectados_count == NUM_CLIENTES:
                    todos_conectados.set()

                await todos_conectados.wait()

                for seq in range(MSGS_POR_CLIENTE):
                    tag = f"LOAD-{run_id}-{bot_id:02d}-{seq:02d}"
                    tempos_envio[tag] = time.perf_counter()
                    await ws.send(json.dumps({"evento": "enviar_mensagem", "texto": tag}))
                    await asyncio.sleep(0.02)

                try:
                    await asyncio.wait_for(todas_entregas_ok.wait(), timeout=10.0)
                except asyncio.TimeoutError:
                    pass
                finally:
                    task_recv.cancel()
        except Exception as e:
            erros_conexao += 1
            print(f"[ERRO] {usuario} na porta {porta}: {e}")

    print(f"=== Teste de Carga: {NUM_CLIENTES} clientes em {len(portas)} instâncias ({', '.join(portas)}) ===")
    inicio = time.perf_counter()
    await asyncio.gather(*(cliente_bot(i) for i in range(NUM_CLIENTES)))
    duracao = time.perf_counter() - inicio

    taxa_entrega = (entregas_recebidas / total_esperado_entregas) * 100 if total_esperado_entregas else 0
    lat_media = statistics.mean(latencias_ms) if latencias_ms else 0
    lat_max = max(latencias_ms) if latencias_ms else 0
    vazao = entregas_recebidas / duracao if duracao > 0 else 0

    print("\n--- Resultados ---")
    print(f"Instâncias testadas : {portas}")
    print(f"Clientes conectados : {NUM_CLIENTES - erros_conexao}/{NUM_CLIENTES}")
    print(f"Mensagens enviadas  : {total_esperado_envio}")
    print(f"Entregas esperadas  : {total_esperado_entregas}")
    print(f"Entregas recebidas  : {entregas_recebidas} ({taxa_entrega:.2f}%)")
    print(f"Latência média      : {lat_media:.2f} ms")
    print(f"Latência máxima     : {lat_max:.2f} ms")
    print(f"Vazão total         : {vazao:.1f} entregas/s")
    print(f"Tempo total         : {duracao:.2f} s")


if __name__ == "__main__":
    portas_arg = sys.argv[1:] if len(sys.argv) > 1 else ["8001", "8002"]
    asyncio.run(rodar_teste_carga(portas_arg))