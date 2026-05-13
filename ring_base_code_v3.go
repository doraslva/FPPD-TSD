// Código exemplo para o trabaho de sistemas distribuidos (eleicao em anel)
// By Cesar De Rose - 2026

package main

import (
	"fmt"
	"sync"
)

type mensagem struct {
	tipo  int    // tipo da mensagem para fazer o controle do que fazer (eleição, confirmacao da eleicao)
	corpo [6]int // conteudo da mensagem para colocar os ids (usar um tamanho compativel com o numero de processos no anel)
}

var (
	chans = []chan mensagem{ // vetor de canais para formar o anel de eleicao - chan[0], chan[1] and chan[2] ...
		make(chan mensagem),
		make(chan mensagem),
		make(chan mensagem),
		make(chan mensagem),
		make(chan mensagem),
	}
	controle = make(chan int)
	wg       sync.WaitGroup // wg is used to wait for the program to finish

	// IMPORTANTE - em sistemas distribuídos não temos memória compartilha de forma que 
	// não podem ser usadas variáveis globais no trabalho além das que foram declaradas acima
)

func max(arr [6]int) int {
	if len(arr) == 0 {
		panic("array vazio")
	}

	max := arr[0]
	for _, v := range arr {
		if v > max {
			max = v
		}
	}
	return max
}

func ElectionControler(in chan int) {
	defer wg.Done()

	var temp mensagem

	// comandos para o anel iniciam aqui (para servir de exemplo)

	// mudar o processo 4 - canal de entrada 3 - para falho (defini mensagem tipo 2 pra isto)
	temp.tipo = 2
	chans[3] <- temp
	fmt.Printf("[Controlador] Mudando o processo 4 (líder) para FALHO...\n")

	fmt.Printf("[Controlador] Confirmação recebida: %d\n\n", <-in) // receber e imprimir confirmação

	temp.tipo = 2
	chans[0] <- temp
	fmt.Printf("[Controlador] Mudando o processo 1 para FALHO...\n")

	fmt.Printf("[Controlador] Confirmação recebida: %d\n\n", <-in) // receber e imprimir confirmação

	// mudar o processo 1 - canal de entrada 0 - para falho (defini mensagem tipo 2 pra isto)

	temp.tipo = 4
	chans[2] <- temp
	fmt.Printf("[Controlador] Iniciando eleição através do processo 3...\n")
	fmt.Printf("[Controlador] Confirmação recebida: %d\n\n", <-in) // receber e imprimir confirmação

	// matar os outrs processos com mensagens não conhecidas (só pra cosumir a leitura)
	fmt.Printf("[Controlador] Enviando mensagem de encerramento para os processos restantes...\n")
	temp.tipo = 7
	chans[3] <- temp
	chans[2] <- temp
	chans[1] <- temp
	chans[0] <- temp

	fmt.Println("[Controlador] Processo controlador concluído com sucesso.\n")
}

func ElectionStage(TaskId int, in chan mensagem, out chan mensagem, leader int) {
	defer wg.Done()

	// variaveis locais que indicam se este processo é o lider e se esta ativo
	// estas variáveis só podem ser alteradas pelo recebimento de mensagens nos canais

	var actualLeader int
	var bFailed bool = false // todos inciam sem falha

	actualLeader = leader // indicação do lider veio por parâmatro
	
	for {
		temp := <-in // ler mensagem (só esta consumindo uma mensagem)
		             // no trabalho precisa ser um laço e funcioar até uma mensagem de término
	
		fmt.Printf("[Processo %d] Recebeu msg tipo %d | Conteúdo: [%2d, %2d, %2d, %2d, %2d, %2d]\n", 
			TaskId, temp.tipo, temp.corpo[0], temp.corpo[1], temp.corpo[2], temp.corpo[3], temp.corpo[4], temp.corpo[5])

		switch temp.tipo {
		case 2: // Mensagem para falhar
			{
				bFailed = true
				fmt.Printf("[Processo %d] Status: FALHO (Falha = %v) | Líder atual registrado: %d\n", TaskId, bFailed, actualLeader)
				controle <- -5
			}
		case 3: // Mensagem para não falhar
			{
				bFailed = false
				fmt.Printf("[Processo %d] Status: RECUPERADO (Falha = %v) | Líder atual registrado: %d\n", TaskId, bFailed, actualLeader)
				controle <- -5
			}
		case 4: // Iniciar eleição
			{
				temp.corpo = [6]int{-1,-1,-1,-1,-1,-1}
				temp.tipo = 5
				fmt.Printf("[Processo %d] Dando início ao processo de nova eleição...\n", TaskId)
				temp.corpo[TaskId] = TaskId
				fmt.Printf("[Processo %d] Adicionou seu próprio ID na votação.\n", TaskId)
				out <- temp
			}
		case 5: // Mensagem de votação
			{
				if bFailed {
					out <- temp
				} else {
					if contains(temp.corpo, TaskId) {
						actualLeader = max(temp.corpo)
						temp.tipo = 6
						fmt.Printf("[Processo %d] Processo de votação circulou completamente e foi encerrado.\n", TaskId)
						temp.corpo = [6]int{actualLeader, 0, 0 ,0 ,0, 0}
						out <- temp
					} else {
						temp.corpo[TaskId] = TaskId
						fmt.Printf("[Processo %d] Adicionou seu próprio ID na votação.\n", TaskId)
						out <- temp
					}
				}
			}
		case 6: // Confirmar novo líder
			{
				if actualLeader == temp.corpo[0] {
					fmt.Printf("[Processo %d] Nova eleição oficializada. O PROCESSO %v é o novo líder do anel!\n", TaskId, actualLeader)
					controle <- -5
				} else {
					actualLeader = temp.corpo[0]
					out <- temp
					fmt.Printf("[Processo %d] Atualizou seu registro de líder para %v e repassou o aviso.\n", TaskId, actualLeader)
				}
			}
		case 7: // Encerramento
			{
				fmt.Printf("[Processo %d] Encerrando atividades. Último líder registrado: %v\n", TaskId, actualLeader)
				return 
			}
		default:
			{
				fmt.Printf("[Processo %d] Erro: Tipo de mensagem desconhecida. Líder atual registrado: %d\n", TaskId, actualLeader)
			}
		}
	}
	fmt.Printf("[Processo %d] Goroutine finalizada.\n", TaskId)
}

func contains(arr [6]int, value int) bool {
	for _, v := range arr {
		if v == value {
			return true
		}
	}
	return false
}

func main() {

	wg.Add(5) // Add a count of four, one for each goroutine

	// criar os processo do anel de eleicao

	go ElectionStage(0, chans[4], chans[0], 4) // não é lider, é o processo 4
	go ElectionStage(1, chans[0], chans[1], 4) // não é lider, é o processo 4
	go ElectionStage(2, chans[1], chans[2], 4) // não é lider, é o processo 4
	go ElectionStage(3, chans[2], chans[3], 4) // não é lider, é o processo 4
	go ElectionStage(4, chans[3], chans[4], 4) // este é o lider
	
	fmt.Println("\n[Sistema] Anel de processos criado com sucesso.")

	// criar o processo controlador

	go ElectionControler(controle)

	fmt.Println("[Sistema] Processo controlador criado com sucesso.\n")
	fmt.Println("--------------------------------------------------")

	wg.Wait() // Wait for the goroutines to finish
}
