package whatsmeow_service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/patrickmn/go-cache"
	"go.mau.fi/whatsmeow"
	waAdv "go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/types"
	"gorm.io/gorm"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/safemap"
)

func TestEsperaDaTentativaCresceAteOTeto(t *testing.T) {
	esperado := []time.Duration{2, 5, 10, 20, 40, 80, 160, 300, 300, 300}
	for n, segundos := range esperado {
		if got := esperaDaTentativa(n, 0.5); got != segundos*time.Second {
			t.Errorf("tentativa %d: %s, esperado %s", n, got, segundos*time.Second)
		}
	}
	if got := esperaDaTentativa(7, 0); got != 240*time.Second {
		t.Errorf("variação mínima: %s", got)
	}
	if got := esperaDaTentativa(7, 1); got != 360*time.Second {
		t.Errorf("variação máxima: %s", got)
	}
}

func TestConexaoFoiEstavel(t *testing.T) {
	agora := time.Now()
	casos := map[string]struct {
		autenticouEm time.Time
		quer         bool
	}{
		"nunca autenticou (recusa 500 do incidente)": {time.Time{}, false},
		"caiu logo depois de entrar":                 {agora.Add(-10 * time.Second), false},
		"ficou de pé":                                {agora.Add(-2 * time.Minute), true},
	}
	for nome, caso := range casos {
		if got := conexaoFoiEstavel(caso.autenticouEm, agora); got != caso.quer {
			t.Errorf("%s: %v, esperado %v", nome, got, caso.quer)
		}
	}
}

// relogioFalso guarda os agendamentos para o teste disparar à mão.
type relogioFalso struct {
	mu      sync.Mutex
	esperas []time.Duration
	fila    []func()
}

func (r *relogioFalso) depois(d time.Duration, f func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.esperas = append(r.esperas, d)
	r.fila = append(r.fila, f)
}

func (r *relogioFalso) disparar() bool {
	r.mu.Lock()
	if len(r.fila) == 0 {
		r.mu.Unlock()
		return false
	}
	f := r.fila[0]
	r.fila = r.fila[1:]
	r.mu.Unlock()
	f()
	return true
}

func (r *relogioFalso) total() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.esperas)
}

func TestAgendarTemUmaTentativaPorInstanciaEEsperaCrescente(t *testing.T) {
	relogio := &relogioFalso{}
	r := novasReconexoes()
	r.depois = relogio.depois

	vezes := 0
	tentar := func() bool { vezes++; return vezes < 4 }

	if _, ok := r.agendar("a", false, tentar); !ok {
		t.Fatal("a primeira queda deveria agendar")
	}
	if _, ok := r.agendar("a", false, tentar); ok {
		t.Fatal("segunda queda com tentativa pendente não pode agendar outra")
	}
	for relogio.disparar() {
	}

	if vezes != 4 || relogio.total() != 4 {
		t.Fatalf("tentativas=%d agendamentos=%d, esperado 4 e 4", vezes, relogio.total())
	}
	for i := 1; i < len(relogio.esperas); i++ {
		if relogio.esperas[i] <= relogio.esperas[i-1] {
			t.Fatalf("a espera não cresceu: %v", relogio.esperas)
		}
	}

	r.agendar("a", true, func() bool { return false })
	if ultima := relogio.esperas[len(relogio.esperas)-1]; ultima > 3*time.Second {
		t.Fatalf("conexão estável deveria zerar a espera, veio %s", ultima)
	}
}

func TestPartidaUnicaPorInstanciaEExpira(t *testing.T) {
	agora := time.Now()
	r := novasReconexoes()
	r.agora = func() time.Time { return agora }

	concluirVelha, ok := r.iniciarPartida("a")
	if !ok {
		t.Fatal("a primeira partida deveria passar")
	}
	if _, ok := r.iniciarPartida("a"); ok {
		t.Fatal("duas partidas ao mesmo tempo abririam dois clientes")
	}
	if _, ok := r.iniciarPartida("b"); !ok {
		t.Fatal("outra instância não pode ser bloqueada")
	}

	agora = agora.Add(partidaExpira)
	concluirNova, ok := r.iniciarPartida("a")
	if !ok {
		t.Fatal("partida travada deveria expirar")
	}
	concluirVelha()
	if !r.emPartida("a") {
		t.Fatal("a partida expirada não pode liberar a reserva da nova")
	}
	concluirNova()
	if r.emPartida("a") {
		t.Fatal("a reserva deveria ter sido liberada")
	}
}

// repositorioFalso cobre só o que a reconexão usa.
type repositorioFalso struct {
	instance_repository.InstanceRepository
	mu         sync.Mutex
	instancias map[string]instance_model.Instance
	erro       error
}

func (f *repositorioFalso) GetInstanceByID(id string) (*instance_model.Instance, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.erro != nil {
		return nil, f.erro
	}
	instance, ok := f.instancias[id]
	if !ok {
		return nil, gorm.ErrRecordNotFound
	}
	return &instance, nil
}

func (f *repositorioFalso) UpdateConnected(id string, conectado bool, motivo string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if instance, ok := f.instancias[id]; ok {
		instance.Connected, instance.DisconnectReason = conectado, motivo
		f.instancias[id] = instance
	}
	return nil
}

func (f *repositorioFalso) lista(filtro func(instance_model.Instance) bool) []*instance_model.Instance {
	f.mu.Lock()
	defer f.mu.Unlock()
	var saida []*instance_model.Instance
	for _, instance := range f.instancias {
		if filtro(instance) {
			saida = append(saida, &instance)
		}
	}
	return saida
}

func (f *repositorioFalso) GetAll(string) ([]*instance_model.Instance, error) {
	return f.lista(func(instance_model.Instance) bool { return true }), nil
}

func (f *repositorioFalso) GetAllConnectedInstancesByClientName(string) ([]*instance_model.Instance, error) {
	return f.lista(func(i instance_model.Instance) bool { return i.Connected }), nil
}

// proxyMorto faz todo Connect falhar na hora, sem chegar ao WhatsApp.
const proxyMorto = `{"protocol":"http","host":"127.0.0.1","port":"1","username":"u","password":"p"}`

func servicoDeTeste(t *testing.T) (whatsmeowService, *repositorioFalso, *relogioFalso) {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "dbdata"), 0o755); err != nil {
		t.Fatal(err)
	}
	reset := func() {
		sharedAuthContainerMu.Lock()
		defer sharedAuthContainerMu.Unlock()
		if sharedAuthContainer != nil {
			_ = sharedAuthContainer.Close()
			sharedAuthContainer = nil
		}
	}
	reset()
	t.Cleanup(reset)

	relogio := &relogioFalso{}
	r := novasReconexoes()
	r.depois = relogio.depois
	repo := &repositorioFalso{instancias: map[string]instance_model.Instance{}}
	// Versão fixa para não buscar a do WhatsApp Web na internet.
	cfg := &config.Config{WhatsappVersionMajor: 2, WhatsappVersionMinor: 3000, WhatsappVersionPatch: 1, WaDebug: "ERROR", LogDirectory: t.TempDir()}

	return whatsmeowService{
		instanceRepository: repo,
		config:             cfg,
		exPath:             dir,
		killChannel:        safemap.New[chan bool](),
		clientPointer:      safemap.New[*whatsmeow.Client](),
		myClientPointer:    safemap.New[*MyClient](),
		userInfoCache:      cache.New(time.Minute, time.Minute),
		loggerWrapper:      logger_wrapper.NewLoggerManager(cfg),
		reconexoes:         r,
	}, repo, relogio
}

func parear(t *testing.T, w whatsmeowService, jid string) {
	t.Helper()
	container, err := w.getAuthContainer()
	if err != nil {
		t.Fatal(err)
	}
	device := container.NewDevice()
	id, err := types.ParseJID(jid)
	if err != nil {
		t.Fatal(err)
	}
	device.ID = &id
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details:             []byte{1},
		AccountSignature:    make([]byte, 64),
		AccountSignatureKey: make([]byte, 32),
		DeviceSignature:     make([]byte, 64),
	}
	if err := container.PutDevice(context.Background(), device); err != nil {
		t.Fatal(err)
	}
}

func idDeTeste(n int) string { return fmt.Sprintf("00000000-0000-0000-0000-%012d", n) }

func esperar(t *testing.T, oque string, cond func() bool) {
	t.Helper()
	limite := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(limite) {
			t.Fatalf("não aconteceu: %s", oque)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// O incidente de 14/12: vários números caindo e religando juntos. Com os mapas
// sem trava este teste morre com "concurrent map read and map write".
func TestMuitasInstanciasCaindoJuntasNaoQuebramNemFicamParaTras(t *testing.T) {
	w, repo, relogio := servicoDeTeste(t)
	const total, rodadas = 12, 5

	for n := range total {
		jid := fmt.Sprintf("55119%08d:%d@s.whatsapp.net", n, n+1)
		parear(t, w, jid)
		repo.instancias[idDeTeste(n)] = instance_model.Instance{Id: idDeTeste(n), Jid: jid, Token: idDeTeste(n), Proxy: proxyMorto}
	}

	var wg sync.WaitGroup
	for n := range total {
		for range 3 { // API, vigia e timer pedindo ao mesmo tempo
			wg.Add(1)
			go func() { defer wg.Done(); _ = w.StartInstance(idDeTeste(n)) }()
		}
	}
	wg.Wait()
	esperar(t, "todas reagendadas na primeira falha", func() bool { return relogio.total() >= total })

	for rodada := range rodadas {
		antes := relogio.total()
		for range total {
			wg.Add(1)
			go func() { defer wg.Done(); relogio.disparar() }()
		}
		wg.Wait()
		esperar(t, fmt.Sprintf("todas reagendadas na rodada %d", rodada), func() bool { return relogio.total() >= antes+total })
	}

	for n := range total {
		if w.clientPointer.Get(idDeTeste(n)) != nil {
			t.Errorf("instância %d ficou com ponteiro morto", n)
		}
		if i, _ := repo.GetInstanceByID(idDeTeste(n)); i.Connected || i.DisconnectReason != motivoReconectando {
			t.Errorf("instância %d com estado errado: %+v", n, i)
		}
	}
}

func TestTentarReconectarSoDesisteComCerteza(t *testing.T) {
	w, repo, _ := servicoDeTeste(t)
	const pareado, saiu = "5511900000001:1@s.whatsapp.net", "5511900000002:2@s.whatsapp.net"
	parear(t, w, pareado)
	repo.instancias[idDeTeste(1)] = instance_model.Instance{Id: idDeTeste(1), Jid: pareado, Proxy: proxyMorto}
	repo.instancias[idDeTeste(2)] = instance_model.Instance{Id: idDeTeste(2), Jid: saiu, Proxy: proxyMorto}

	if w.tentarReconectar(idDeTeste(9)) {
		t.Error("instância apagada deveria desistir")
	}
	if w.tentarReconectar(idDeTeste(2)) || w.clientPointer.Get(idDeTeste(2)) != nil {
		t.Error("aparelho sem pareamento deveria desistir sem abrir cliente nem QR")
	}
	repo.erro = errors.New("sorry, too many clients already")
	if !w.tentarReconectar(idDeTeste(1)) {
		t.Error("banco fora deveria agendar de novo")
	}
}

func TestQuedaDeClienteAntigoNaoMexeNoAtual(t *testing.T) {
	w, repo, relogio := servicoDeTeste(t)
	antigo, atual := &whatsmeow.Client{}, &whatsmeow.Client{}
	repo.instancias[idDeTeste(1)] = instance_model.Instance{Id: idDeTeste(1), Connected: true}
	w.clientPointer.Set(idDeTeste(1), atual)

	w.clienteCaiu(idDeTeste(1), antigo)
	if w.clientPointer.Get(idDeTeste(1)) != atual || relogio.total() != 0 || !repo.instancias[idDeTeste(1)].Connected {
		t.Fatal("a queda do cliente antigo mexeu no atual")
	}

	w.clienteCaiu(idDeTeste(1), atual)
	if w.clientPointer.Get(idDeTeste(1)) != nil || relogio.total() != 1 || repo.instancias[idDeTeste(1)].Connected {
		t.Fatal("a queda do cliente atual deveria soltar o ponteiro e agendar uma tentativa")
	}
}

func TestPartidaReligaConectadasECaidasPareadas(t *testing.T) {
	w, repo, relogio := servicoDeTeste(t)
	jid := func(n int) string { return fmt.Sprintf("55119%08d:%d@s.whatsapp.net", n, n) }
	for _, n := range []int{1, 2, 3} {
		parear(t, w, jid(n))
	}
	nova := func(n int, jid string, conectada bool, motivo string) {
		repo.instancias[idDeTeste(n)] = instance_model.Instance{Id: idDeTeste(n), Jid: jid, Token: idDeTeste(n), Connected: conectada, DisconnectReason: motivo, Proxy: proxyMorto}
	}
	nova(1, jid(1), true, "")
	nova(2, jid(2), false, motivoReconectando)
	nova(3, jid(3), false, "qualquer outro motivo")
	nova(4, jid(4), false, motivoReconectando) // saiu do celular: sem aparelho
	nova(5, "", false, "")                     // nunca pareou
	nova(6, jid(1), false, motivoReconectando) // mesmo aparelho da 1

	w.ConnectOnStartup("docadv")
	esperar(t, "três partidas", func() bool { return relogio.total() >= 3 })
	time.Sleep(200 * time.Millisecond)

	if relogio.total() != 3 {
		t.Fatalf("partidas=%d, esperado 3 (1, 2 e 3)", relogio.total())
	}
	for _, n := range []int{4, 5, 6} {
		if _, ok := w.killChannel.Lookup(idDeTeste(n)); ok {
			t.Errorf("a instância %d não deveria ter sido iniciada", n)
		}
	}
}
