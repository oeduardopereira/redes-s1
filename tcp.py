import asyncio
from tcputils import *
import random
import time

TIMEOUT_INTERVAL = 1.0  # segundos (RTO inicial, antes de medir o primeiro SampleRTT)

class TcpPacket:
    def __init__(self, src_port, dst_port, seq_no, ack_no, flags, window_size, checksum, urg_ptr,
                 payload):
        self.src_port = src_port
        self.dst_port = dst_port
        self.seqn = seq_no
        self.ackn = ack_no
        self.flags = flags
        self.win_size = window_size
        self.checksum = checksum
        self.urg_ptr = urg_ptr
        self.payload = payload

    def __str__(self):
        return f"[[ src_port={self.src_port}, dst_port={self.dst_port} seqn={self.seqn} ackn={self.ackn} flags={self.flags} ]]"
    

class Servidor:
    def __init__(self, rede, porta):
        self.rede = rede
        self.porta = porta
        self.established_connections = {}
        self.pending_connections = {}
        self.callback = None
        self.rede.registrar_recebedor(self._rdt_rcv)

    def registrar_monitor_de_conexoes_aceitas(self, callback):
        """
        Usado pela camada de aplicação para registrar uma função para ser chamada
        sempre que uma nova conexão for aceita
        """
        self.callback = callback

    def _rdt_rcv(self, src_addr, dst_addr, segment):
        src_port, dst_port, seq_no, ack_no, \
            flags, window_size, checksum, urg_ptr = read_header(segment)

        if dst_port != self.porta:
            # Ignora segmentos que não são destinados à porta do nosso servidor
            return
        
        if not self.rede.ignore_checksum and calc_checksum(segment, src_addr, dst_addr) != 0:
            print('descartando segmento com checksum incorreto')
            return

        payload = segment[4*(flags>>12):]
        id_conexao = (src_addr, src_port, dst_addr, dst_port)

        packet = TcpPacket(src_port, dst_port, seq_no, ack_no, flags,
                           window_size, checksum, urg_ptr, payload)

        if (packet.flags & FLAGS_SYN) == FLAGS_SYN:
            # A flag SYN estar setada significa que é um cliente tentando estabelecer uma conexão nova
            conexao = self.pending_connections[id_conexao] = Conexao(self, id_conexao, False, packet.seqn)
            syn_ack_header = make_header(packet.dst_port, packet.src_port, conexao.seq, conexao.ack, (FLAGS_SYN | FLAGS_ACK))

            print(f"Pacote SYN recebido: {packet}")

            complete_header = fix_checksum(syn_ack_header, dst_addr, src_addr)

            self.rede.enviar(complete_header, src_addr)
            conexao.seq += 1
            print(f"Pacote ACK enviado: {syn_ack_header} -> {src_addr}")

            if self.callback:
                self.callback(conexao)
        elif id_conexao in self.pending_connections and (packet.flags & FLAGS_ACK) == FLAGS_ACK:
            # estabelecer conexão
            print(f"Estabelecendo conexão: {id_conexao}")
            conexao = self.pending_connections.pop(id_conexao)
            self.established_connections[id_conexao] = conexao

            # o ACK final do handshake pode carregar dados e/ou FIN
            conexao._rdt_rcv(packet)
        elif id_conexao in self.established_connections:
            # Passa para a conexão adequada se ela já estiver estabelecida
            self.established_connections[id_conexao]._rdt_rcv(packet)
        else:
            print(f"Pacote associado a uma conexão desconhecida: {str(packet)}")
            print(f"Conexões pendentes: {self.pending_connections}")


class Conexao:
    def __init__(self, servidor, id_conexao, established, src_seq):
        self.servidor = servidor
        self.id_conexao = id_conexao
        self.callback = None
        self.established = established
        self.seq = random.randint(1000000, 9999999)
        self.ack = src_seq + 1
        self.queue = {}
        self.cwnd = MSS  # congestion window começa com 1 MSS
        self.acks_recebidos = 0  # quantos ACKs já recebemos na janela atual
        self.dados_pendentes = b''
        # seq -> (dados, instante do envio, já foi retransmitido?)
        self.dados_enviados = {}
        self.base_seq = None
        self.timer = None
        self.encerrada = False

        # variáveis do cálculo do TimeoutInterval (Passo 6)
        self.estimated_rtt = None
        self.dev_rtt = None
        self.timeout_interval = TIMEOUT_INTERVAL

        print(f"    INIT: [SEQ={self.seq} & ACK={self.ack}]")

    def _atualizar_rtt(self, sample_rtt):
        if self.estimated_rtt is None:
            # primeira medição da conexão (RFC 2988)
            self.estimated_rtt = sample_rtt
            self.dev_rtt = sample_rtt / 2
        else:
            self.estimated_rtt = 0.875 * self.estimated_rtt + 0.125 * sample_rtt
            self.dev_rtt = 0.75 * self.dev_rtt + \
                0.25 * abs(sample_rtt - self.estimated_rtt)
        self.timeout_interval = self.estimated_rtt + 4 * self.dev_rtt

    def _timeout_handler(self):
        self.timer = None
        # quando der timeout, reduzimos a janela pela metade (Multiplicative Decrease)
        print(f"  [TIMEOUT] Deu timeout! Reduzindo janela de {self.cwnd // MSS} MSS...")
        # mantém a janela como múltiplo inteiro de MSS
        self.cwnd = max(MSS, (self.cwnd // (2 * MSS)) * MSS)
        self.acks_recebidos = 0

        if self.dados_enviados:
            seq_mais_antigo = min(self.dados_enviados)
            dados, enviado_em, _ = self.dados_enviados[seq_mais_antigo]
            # segmento retransmitido não deve gerar amostra de RTT (Karn)
            self.dados_enviados[seq_mais_antigo] = (dados, enviado_em, True)

            header = make_header(self.servidor.porta, self.id_conexao[1],
                                 seq_mais_antigo, self.ack, FLAGS_ACK)
            segmento = fix_checksum(header + dados,
                                    self.id_conexao[0], self.id_conexao[2])
            print(f"Retransmitindo {len(dados)} bytes...")
            self.servidor.rede.enviar(segmento, self.id_conexao[0])
            self.reset_timer(self.timeout_interval)

    def _enviar_pendentes(self):
        if self.base_seq is None:
            self.base_seq = self.seq

        # enquanto couber na janela e houver dados pendentes, envia MSS por vez
        while self.dados_pendentes and (self.seq - self.base_seq) < self.cwnd:
            pedaco = self.dados_pendentes[:MSS]
            self.dados_pendentes = self.dados_pendentes[MSS:]

            seq_atual = self.seq
            self.seq += len(pedaco)
            self.dados_enviados[seq_atual] = (pedaco, time.time(), False)

            header = make_header(self.servidor.porta, self.id_conexao[1],
                                 seq_atual, self.ack, FLAGS_ACK)
            segmento = fix_checksum(header + pedaco,
                                    self.id_conexao[0], self.id_conexao[2])
            print(f"Enviando {len(pedaco)} bytes...")
            self.servidor.rede.enviar(segmento, self.id_conexao[0])

        if self.dados_enviados and self.timer is None:
            self.reset_timer(self.timeout_interval)

    def _processar_ack(self, ackn):
        if self.base_seq is None:
            return
        if ackn <= self.base_seq:
            return

        confirmados = 0
        amostra = None
        agora = time.time()
        for seq in sorted(self.dados_enviados):
            dados, enviado_em, retransmitido = self.dados_enviados[seq]
            if seq + len(dados) <= ackn:
                # só medimos RTT de segmentos enviados uma única vez
                if not retransmitido:
                    amostra = agora - enviado_em
                del self.dados_enviados[seq]
                confirmados += 1

        if confirmados == 0:
            return

        if amostra is not None:
            self._atualizar_rtt(amostra)

        self.base_seq = ackn
        self.acks_recebidos += confirmados

        # se confirmou uma janela inteira, aumenta 1 MSS
        if self.acks_recebidos >= self.cwnd // MSS:
            self.cwnd += MSS
            self.acks_recebidos = 0
            print(f"  [AIMD] Janela aumentada para {self.cwnd // MSS} MSS")

        # reinicia o timer para o segmento mais antigo que ainda não foi confirmado
        if self.dados_enviados:
            self.reset_timer(self.timeout_interval)
        elif self.timer:
            self.timer.cancel()
            self.timer = None

        self._enviar_pendentes()

    def _enviar_ack(self):
        ack_header = make_header(self.servidor.porta, self.id_conexao[1],
                                 self.seq, self.ack, FLAGS_ACK)
        segmento = fix_checksum(ack_header,
                                self.id_conexao[0], self.id_conexao[2])
        self.servidor.rede.enviar(segmento, self.id_conexao[0])

    def _rdt_rcv(self, packet: TcpPacket):
        # primeiro trata ACK dos nossos dados enviados
        if (packet.flags & FLAGS_ACK) == FLAGS_ACK:
            self._processar_ack(packet.ackn)

        # conexão já encerrada: não entrega mais dados à aplicação
        if self.encerrada:
            return

        if (packet.flags & FLAGS_FIN) == FLAGS_FIN:
            if packet.seqn == self.ack:
                self.ack += 1
            print(f"Encerrando Conexao[{self.id_conexao}]!")
            self.encerrada = True
            self._enviar_ack()
            if self.callback:
                self.callback(self, b'')
            return

        # Confirma todo segmento com dados (mesmo duplicado ou fora de ordem),
        # como pede o Passo 2. Segmentos que só carregam ACK não são confirmados
        # para não entrar em loop de ACKs.
        if packet.payload:
            if packet.seqn == self.ack:
                self.ack += len(packet.payload)
                if self.callback:
                    self.callback(self, packet.payload)
            self._enviar_ack()

    # Os métodos abaixo fazem parte da API

    def registrar_recebedor(self, callback):
        """
        Usado pela camada de aplicação para registrar uma função para ser chamada
        sempre que dados forem corretamente recebidos
        """
        self.callback = callback

    def enviar(self, dados):
        """
        Usado pela camada de aplicação para enviar dados
        """
        if not dados:
            return
        self.dados_pendentes += dados
        self._enviar_pendentes()

    def fechar(self):
        """
        Usado pela camada de aplicação para fechar a conexão
        """
        header = make_header(self.servidor.porta, self.id_conexao[1],
                             self.seq, self.ack, FLAGS_FIN | FLAGS_ACK)
        segmento = fix_checksum(header,
                                self.id_conexao[0], self.id_conexao[2])
        self.servidor.rede.enviar(segmento, self.id_conexao[0])
        self.seq += 1
        self.encerrada = True

    def reset_timer(self, delay):
        if self.timer:
            self.timer.cancel()
        loop = self._get_loop()
        self.timer = loop.call_later(delay, self._timeout_handler)

    @staticmethod
    def _get_loop():
        try:
            return asyncio.get_running_loop()
        except RuntimeError:
            pass
        try:
            loop = asyncio.get_event_loop()
        except RuntimeError:
            loop = None
        if loop is None or loop.is_closed():
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
        return loop