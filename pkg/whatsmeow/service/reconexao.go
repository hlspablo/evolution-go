package whatsmeow_service

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"gorm.io/gorm"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/evolution-foundation/evolution-go/pkg/utils"
)

// Reconexão do DOC ADV. Em 14/12/2026 o WhatsApp recusou conexões por 1h40; a
// Evolution tentava de novo a cada 2 s, sem limite, e quem estava fora quando o
// processo reiniciou nunca mais voltou. Aqui a espera cresce, há no máximo uma
// tentativa agendada por instância e nenhum número pareado fica para trás.

const (
	motivoReconectando = "Reconnecting"

	// Só uma conexão que durou isto zera a espera: cair logo depois de entrar
	// conta como falha seguida.
	conexaoEstavel = time.Minute

	// Uma partida travada não pode bloquear a instância para sempre.
	partidaExpira = 3 * time.Minute
)

// devicePropsMu protege store.DeviceProps, que é um só para o processo inteiro.
var devicePropsMu sync.Mutex

var esperasDeReconexao = []time.Duration{
	2 * time.Second, 5 * time.Second, 10 * time.Second, 20 * time.Second,
	40 * time.Second, 80 * time.Second, 160 * time.Second, 300 * time.Second,
}

// esperaDaTentativa devolve a espera da tentativa n (a partir de 0) com variação
// de ±20%, para os números que caíram juntos não voltarem no mesmo instante.
// sorteio vai de 0 a 1.
func esperaDaTentativa(n int, sorteio float64) time.Duration {
	if n < 0 {
		n = 0
	}
	if n >= len(esperasDeReconexao) {
		n = len(esperasDeReconexao) - 1
	}
	return time.Duration(float64(esperasDeReconexao[n]) * (0.8 + 0.4*sorteio))
}

// conexaoFoiEstavel recebe a hora da última autenticação do cliente. Zero quer
// dizer que o WhatsApp recusou antes de autenticar, o caso do incidente.
func conexaoFoiEstavel(autenticouEm, agora time.Time) bool {
	return !autenticouEm.IsZero() && agora.Sub(autenticouEm) >= conexaoEstavel
}

// reconexoes guarda, por instância, a partida em curso, a tentativa agendada e
// quantas falharam seguidas. Nada de banco nem de rede com a trava presa.
type reconexoes struct {
	mu        sync.Mutex
	falhas    map[string]int
	agendadas map[string]bool
	partidas  map[string]time.Time
	depois    func(time.Duration, func())
	agora     func() time.Time
}

func novasReconexoes() *reconexoes {
	return &reconexoes{
		falhas:    make(map[string]int),
		agendadas: make(map[string]bool),
		partidas:  make(map[string]time.Time),
		depois:    func(d time.Duration, f func()) { time.AfterFunc(d, f) },
		agora:     time.Now,
	}
}

// iniciarPartida reserva a instância para um StartClient. Dois ao mesmo tempo
// abririam dois clientes com o mesmo aparelho e o WhatsApp derrubaria um deles.
// A função devolvida libera a reserva e pode ser chamada mais de uma vez.
func (r *reconexoes) iniciarPartida(id string) (func(), bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	agora := r.agora()
	if desde, ok := r.partidas[id]; ok && agora.Sub(desde) < partidaExpira {
		return nil, false
	}
	r.partidas[id] = agora

	return sync.OnceFunc(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		// Se esta expirou e outra assumiu, a reserva já não é nossa.
		if r.partidas[id].Equal(agora) {
			delete(r.partidas, id)
		}
	}), true
}

func (r *reconexoes) emPartida(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	desde, ok := r.partidas[id]
	return ok && r.agora().Sub(desde) < partidaExpira
}

// agendar marca a próxima tentativa, se ainda não houver uma. tentar devolve
// true quando é preciso agendar de novo.
func (r *reconexoes) agendar(id string, estavel bool, tentar func() bool) (time.Duration, bool) {
	r.mu.Lock()
	if estavel {
		delete(r.falhas, id)
	}
	if r.agendadas[id] {
		r.mu.Unlock()
		return 0, false
	}
	espera := esperaDaTentativa(r.falhas[id], rand.Float64())
	r.falhas[id]++
	r.agendadas[id] = true
	r.mu.Unlock()

	r.depois(espera, func() {
		r.mu.Lock()
		delete(r.agendadas, id)
		r.mu.Unlock()

		if tentar() {
			r.agendar(id, false, tentar)
		}
	})

	return espera, true
}

func (r *reconexoes) esquecer(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.falhas, id)
}

// soltarCliente tira o cliente dos mapas, se ainda for o atual. Sem ponteiro
// morto, o próximo GET /instance/qr religa na hora em vez de responder que "o
// cliente existe mas não está conectado". O killChannel fica: enviar para um
// canal ausente travaria para sempre.
func (w whatsmeowService) soltarCliente(instanceId string, client *whatsmeow.Client) bool {
	soltou := w.clientPointer.DeleteIf(instanceId, func(atual *whatsmeow.Client) bool { return atual == client })
	if soltou {
		w.myClientPointer.DeleteIf(instanceId, func(atual *MyClient) bool { return atual.WAClient == client })
	}
	return soltou
}

// clienteCaiu trata a queda avisada pelo servidor (events.Disconnected).
func (w whatsmeowService) clienteCaiu(instanceId string, client *whatsmeow.Client) {
	if !w.soltarCliente(instanceId, client) {
		return
	}
	w.marcarReconectando(instanceId)
	w.agendarReconexao(instanceId, conexaoFoiEstavel(client.LastSuccessfulConnect, time.Now()))
}

// clienteEncerrado trata as quedas em que insistir na hora só piora (outra
// sessão assumiu, versão recusada, bloqueio temporário). O ponteiro sai do mapa
// para um pedido de QR poder religar, e nada é agendado aqui.
func (w whatsmeowService) clienteEncerrado(instanceId string, client *whatsmeow.Client) {
	client.Disconnect()
	w.soltarCliente(instanceId, client)
}

// partidaFalhou roda quando StartClient sai sem conectar. Antes o número ficava
// preso: o whatsmeow não emite Disconnected quando Connect devolve erro.
// client é nil se a falha veio antes de criar o cliente (banco fora).
func (w whatsmeowService) partidaFalhou(instance *instance_model.Instance, client *whatsmeow.Client) {
	w.clientPointer.DeleteIf(instance.Id, func(atual *whatsmeow.Client) bool {
		return atual == client || !atual.IsConnected()
	})
	if instance.Jid == "" {
		return // Pareamento novo: o próximo pedido de QR começa de novo.
	}
	w.marcarReconectando(instance.Id)
	w.agendarReconexao(instance.Id, false)
}

// clienteSubstituido encerra o laço do StartClient cujo cliente já não é o atual.
// Antes a goroutine antiga sobrava a cada reconexão e ainda escutava o canal de
// kill da nova, podendo derrubar o cliente errado.
func (w whatsmeowService) clienteSubstituido(instanceId string, client *whatsmeow.Client) {
	vivo := client.IsConnected()
	client.Disconnect()

	// Tiraram o ponteiro enquanto este cliente conectava e ninguém ficou no lugar.
	if vivo && client.Store != nil && client.Store.ID != nil && w.clientPointer.Get(instanceId) == nil {
		w.agendarReconexao(instanceId, false)
	}
}

func (w whatsmeowService) marcarReconectando(instanceId string) {
	if err := w.instanceRepository.UpdateConnected(instanceId, false, motivoReconectando); err != nil {
		w.loggerWrapper.GetLogger(instanceId).LogWarn("[%s] Failed to update disconnect status: %v", instanceId, err)
	}
}

func (w whatsmeowService) agendarReconexao(instanceId string, estavel bool) {
	espera, agendou := w.reconexoes.agendar(instanceId, estavel, func() bool {
		return w.tentarReconectar(instanceId)
	})
	if agendou {
		w.loggerWrapper.GetLogger(instanceId).LogInfo("[%s] Reconnection scheduled in %s", instanceId, espera.Round(100*time.Millisecond))
	}
}

// tentarReconectar devolve true quando é preciso agendar de novo. Só desiste com
// certeza: instância apagada ou aparelho sem pareamento. Banco fora não é motivo.
func (w whatsmeowService) tentarReconectar(instanceId string) bool {
	log := w.loggerWrapper.GetLogger(instanceId)

	if w.reconexoes.emPartida(instanceId) {
		return false
	}
	if atual := w.clientPointer.Get(instanceId); atual != nil && atual.IsConnected() {
		return false
	}

	instance, err := w.instanceRepository.GetInstanceByID(instanceId)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		log.LogInfo("[%s] Instance no longer exists, giving up reconnection", instanceId)
		w.reconexoes.esquecer(instanceId)
		return false
	}
	if err != nil {
		log.LogWarn("[%s] Could not load instance, will retry: %v", instanceId, err)
		return true
	}

	if instance.Jid != "" {
		pareado, err := w.aparelhoPareado(instance.Jid)
		if err != nil {
			log.LogWarn("[%s] Could not check paired device, will retry: %v", instanceId, err)
			return true
		}
		if !pareado {
			log.LogInfo("[%s] Device is no longer paired, giving up reconnection", instanceId)
			w.reconexoes.esquecer(instanceId)
			return false
		}
	}

	if err := w.StartInstance(instanceId); err != nil {
		log.LogWarn("[%s] Could not start instance, will retry: %v", instanceId, err)
		return true
	}
	return false
}

func (w whatsmeowService) aparelhoPareado(jidTexto string) (bool, error) {
	container, err := w.getAuthContainer()
	if err != nil {
		return false, err
	}
	jid, ok := utils.ParseJID(jidTexto)
	if !ok {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	device, err := container.GetDevice(ctx, jid)
	if err != nil {
		return false, err
	}
	return device != nil, nil
}

// religarCaidas religa, na subida do servidor, quem estava fora quando o processo
// parou mas continua pareado. ligadas são as que ConnectOnStartup já iniciou.
func (w whatsmeowService) religarCaidas(clientName string, ligadas []*instance_model.Instance) {
	log := w.loggerWrapper.GetLogger(clientName)

	todas, err := w.instanceRepository.GetAll(clientName)
	if err != nil {
		log.LogError("[%s] Error getting instances to reconnect: %s", clientName, err)
		return
	}

	emUso := make(map[string]bool, len(ligadas))
	for _, instance := range ligadas {
		emUso[instance.Jid] = true
	}

	for _, instance := range todas {
		// O mesmo aparelho em duas instâncias faria uma derrubar a outra.
		if instance.Connected || instance.Jid == "" || emUso[instance.Jid] {
			continue
		}
		pareado, err := w.aparelhoPareado(instance.Jid)
		if err == nil && !pareado {
			continue
		}
		emUso[instance.Jid] = true
		log.LogInfo("[%s] Instance '%s' was down but is still paired, reconnecting", clientName, instance.Id)
		if err != nil {
			w.agendarReconexao(instance.Id, false)
			continue
		}
		if err := w.StartInstance(instance.Id); err != nil {
			log.LogError("[%s] Error starting client: %s", clientName, err)
			w.agendarReconexao(instance.Id, false)
		}
	}
}
