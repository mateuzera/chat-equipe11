import asyncio
import json
import uuid
import websockets


async def esperar_evento(ws, tipo_esperado: str, timeout: float = 5.0):
    """Lê eventos do WebSocket até encontrar o tipo esperado."""
    fim = asyncio.get_event_loop().time() + timeout
    while True:
        restante = fim - asyncio.get_event_loop().time()
        if restante <= 0:
            raise TimeoutError(f"Timeout aguardando evento '{tipo_esperado}'")
        raw = await asyncio.wait_for(ws.recv(), timeout=restante)
        pacote = json.loads(raw)
        if pacote.get("evento") == tipo_esperado:
            return pacote


async def rodar_testes_funcionais():
    print("=== Iniciando Testes Funcionais Automatizados ===\n")

    # 1. Validação de nome de usuário inválido (menos de 3 caracteres)
    async with websockets.connect("ws://localhost:8001/ws?usuario=ab") as ws_inv:
        ev = await esperar_evento(ws_inv, "erro")
        assert "Usuário inválido" in ev["dados"]["mensagem"]
    print("[OK] 1. Nome de usuário inválido rejeitado corretamente.")

    # 2. Comunicação entre Instância A (8001) e Instância B (8002) + Validação de mensagem
    texto_teste = f"Teste funcional Pub/Sub {uuid.uuid4().hex[:6]}"
    async with websockets.connect("ws://localhost:8001/ws?usuario=TesteA") as ws_a, \
               websockets.connect("ws://localhost:8002/ws?usuario=TesteB") as ws_b:

        await esperar_evento(ws_a, "lista_usuarios")
        await esperar_evento(ws_b, "lista_usuarios")

        # 2.1 Mensagem acima de 500 caracteres deve retornar erro sem derrubar conexão
        await ws_a.send(json.dumps({"evento": "enviar_mensagem", "texto": "x" * 501}))
        ev_erro = await esperar_evento(ws_a, "erro")
        assert "inválida" in ev_erro["dados"]["mensagem"].lower()
        print("[OK] 2. Mensagem acima de 500 caracteres rejeitada sem derrubar cliente.")

        # 2.2 Envio pela Instância A deve chegar na Instância B via Redis Pub/Sub
        await ws_a.send(json.dumps({"evento": "enviar_mensagem", "texto": texto_teste}))
        ev_msg = await esperar_evento(ws_b, "nova_mensagem")
        assert ev_msg["dados"]["texto"] == texto_teste
        assert ev_msg["dados"]["usuario"] == "TesteA"
        print("[OK] 3. Broadcast em tempo real entre Instância A (:8001) e Instância B (:8002).")

        # 3. Notificação de saída ao desconectar TesteA
        await ws_a.close()
        ev_saiu = await esperar_evento(ws_b, "usuario_saiu")
        assert ev_saiu["dados"]["usuario"] == "TesteA"
        print("[OK] 4. Notificação de saída propagada entre instâncias.")

    # 4. Novo cliente deve receber a mensagem enviada no histórico automático
    async with websockets.connect("ws://localhost:8002/ws?usuario=TesteHist") as ws_h:
        ev_hist = await esperar_evento(ws_h, "historico")
        textos = [m["texto"] for m in ev_hist["dados"]]
        assert texto_teste in textos
        print("[OK] 5. Histórico compartilhado das últimas N mensagens recebido na conexão.")

    print("\n=== Todos os 5 testes funcionais passaram! ===")


if __name__ == "__main__":
    asyncio.run(rodar_testes_funcionais())