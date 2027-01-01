# Mattioli Anime Organizer

Primeira versão para homologação. O scanner mantém o estado em SQLite e
abre mídia apenas para leitura. A biblioteca recebe uma cópia temporária
validada antes da publicação atômica. A política ativa é `never`. Cópias
idênticas são reconhecidas por SHA-256 e conflitos ficam para revisão.

A nomenclatura `SxxExx` gera sugestões. Numeração ambígua, absoluta ou
agrupada deve ser resolvida pela revisão humana. A automação só publica
episódios identificados com regra de título confirmada e evidência de
legenda. A detecção de português usa amostra de texto e deixa PGS,
hardsubs e outros casos sem evidência como inconclusivos.

Em Aprovações, abra **Conteúdo especial e ordem de exibição**. Filmes
relacionados usam por padrão `S0` e o ano de lançamento como episódio.
Se a série já tiver outro filme no mesmo número, informe um número
diferente. Registre manualmente fontes, ordem, relação com as temporadas,
cânone e divergências do Plex. Ordem sem evidência fica inconclusiva.
Os arquivos existentes mantêm os nomes originais.

A API autenticada publica seu schema em `/openapi.json`. O usuário é
`admin`. Use HTTPS pelo Ingress quando o serviço atravessar a rede.
No primeiro teste, habilite simulação e use volumes isolados. Para copiar,
desabilite simulação e aprove um arquivo no painel. A sugestão de IA envia
apenas o nome do arquivo ao endpoint configurado e exige revisão humana.

O RAG Indexer ingere `catalogo.md` em um dataset de exportação separado.
Configure uma origem de indexação com escopo `animes` e monte-a somente
para leitura no Indexer. O Gateway consulta esse escopo com uma credencial
autorizada. A exportação é atômica, periódica e pode ser solicitada pelo
painel. A espera entre sincronizações é configurável.

## Limites desta versão

Extração de PGS, provedores de metadados e integração direta com Plex/qBittorrent e
notificações permanecem pendentes. A política de conflitos exige revisão e
preserva a biblioteca. A ordem dos especiais é registrada pelo operador.

Na versão 0.1.1, o modo `remembered` reutiliza decisões de desempate
memorizadas para o mesmo nome e caminho relativo de filme. A política
padrão continua pedindo confirmação. Casos especiais identificados pelo
nome não seguem a automação de episódios regulares. A configuração
`PRESERVE_EXISTING` mantém grafia de diretórios com correspondência
exata sem distinção de caixa. Com `OCR_FRAMES` maior que zero, o Tesseract
avalia amostras distribuídas da parte inferior do vídeo. A detecção exige
trechos distintos em posições diferentes. O OCR vem desligado.

## Triagem e inventário em 0.2.0

A Central de Resolução mostra a origem, a classificação, as evidências
de FFprobe, os conflitos e exemplos da biblioteca. Um arquivo incerto
exige confirmação de que é anime. Similaridade de nome e grupo é uma
sugestão e nunca habilita cópia automática. Selecionar um exemplo válido
reutiliza a grafia da pasta e a parte fixa do nome; somente o número
do episódio é recalculado. A prévia usa a mesma regra da cópia.

A integração opcional com qBittorrent consulta o inventário e usa os
caminhos mapeados para registrar evidências por arquivo. Em modo estrito,
uma origem mapeada só avança com torrent concluído e arquivo estável.
O login é a única requisição POST ao qBittorrent.

A extração opcional aceita ZIP e TAR/GZIP, com limites de tempo, memória,
espaço, arquivos e bytes. Um processo separado extrai exclusivamente
candidatos de mídia e legendas em diretório temporário. A profundidade de
arquivos aninhados é zero. RAR, 7Z, multipartes e arquivos que exigem senha
ficam para revisão. A aprovação reabre o arquivo e verifica sua identidade.

## TESTE na primeira instalação

A aplicação inicia uma simulação quando `DRY_RUN=true`. O painel
**Resultado esperado** mostra destinos propostos, cópias previstas e
revisões. A análise usa uma base SQLite temporária e guarda apenas o
relatório e o estado da tarefa na base persistente. Cópias, extração de
arquivos compactados, mudanças de regras e exportação RAG ficam bloqueadas.

## Histórico e reaproveitamento da análise

Em **Análise**, pesquise as execuções por número, tipo, status ou
erro. Em **Arquivos analisados**, pesquise por caminho relativo, destino
ou SHA-256. Clique no hash para localizar os registros iguais ou filtre
a lista para mostrar apenas duplicados. O histórico descreve os arquivos
no momento em que foram analisados e pode incluir origens já removidas.

O SQLite em `/data` grava, por vídeo avulso analisado, o hash, a origem,
o caminho e a evidência de mídia. O painel indica quando o resultado veio
do TESTE. A primeira análise lê o arquivo inteiro para calcular o hash.
Em novas varreduras, a aplicação reaproveita a análise quando os
atributos do vídeo, as legendas associadas e os parâmetros de OCR
coincidem. As regras de classificação e o plano de destino são avaliados
novamente. A detecção de hashes iguais não remove arquivos.

Preserve o mesmo PVC ou dataset de `/data` durante o upgrade. A tarefa
interrompida volta à fila com o mesmo número. Ela enumera as origens de novo
e reaproveita os resultados gravados antes da interrupção. Execuções de
versões anteriores a 0.2.6 ainda não gravavam esse cache.

O TESTE também identifica vídeos de conteúdo idêntico que já estão na
biblioteca, inclusive quando foram copiados manualmente e renomeados.
A comparação calcula SHA-256 na biblioteca somente para candidatos com o
mesmo tamanho e amostras iguais no início e no fim. Os hashes da biblioteca são reutilizados enquanto os
arquivos estiverem intactos. No TESTE, uma correspondência exata sem
legendas externas dispensa o probe de mídia. A verificação exige
conteúdo byte a byte igual, portanto versões reencodadas ou alteradas
continuam sujeitas à análise normal.

## Paralelismo da varredura

Em **Configuração → Varredura**, ajuste **Threads de
análise** entre 1 e 16. O padrão é 2. A configuração fica no SQLite
de Data e entra em vigor na próxima varredura, inclusive em TESTE.
A preparação de arquivos usa threads para ler mídia, calcular hashes
e consultar FFmpeg/OCR. A fila aplica as decisões e cópias em ordem.
O número de threads é compartilhado por essas operações de análise.

## Modo TESTE pelo painel

Em **Configuração → Varredura**, use **Desativar TESTE**
e confirme para liberar operações reais. Execute **Varrer origens** ou
use as aprovações conforme sua política. O botão **Ativar TESTE** volta
a bloquear gravações e transforma varreduras operacionais ainda na fila
em simulações. Se houver uma operação real em andamento, aguarde o fim.
Uma simulação iniciada conserva seu modo até terminar.

A escolha fica em SQLite e prevalece sobre o valor inicial do chart.
Use um chart compatível com controle pelo site para montar biblioteca e
exportação com permissão de gravação no pod. O app bloqueia gravações
nesses destinos durante TESTE. As origens seguem somente leitura.

Falhas HTTP de inventário, triagem e outras listas aparecem na seção
afetada, com a rota e o status quando o servidor não envia JSON.
O estado do modo TESTE é carregado separadamente. Consulte o traceback
do pod para identificar a causa de um HTTP 500.

O SQLite de Data usa WAL para permitir que o painel leia o último
estado confirmado durante gravações. Use o PVC padrão ou um dataset
local gravável. Uma disputa de escrita que esgote a espera retorna
HTTP 503 em JSON nas rotas do painel.

Resultados de análise repetem a gravação até três vezes, com intervalo de
três segundos para SQLITE_BUSY/LOCKED. Se o banco continuar ocupado,
o resultado vai para `pending-analysis/<identidade>/<sha256>.json` em
Data. O processo retoma a fila depois das tarefas normais. Uma varredura
pode reaproveitar a análise pendente antes de sua importação. O nome usa
o hash do vídeo e a pasta distingue origens e caminhos de cópias iguais.
A fila guarda o resultado de análise, sem reproduzir aprovações, cópias,
exportações ou transações com outras alterações relacionadas.

## Gravadora dedicada

Em execução pelo servidor, um pool de N threads lê e analisa vídeos e
uma thread adicional serializa as alterações do SQLite. As análises
gravam um arquivo pendente em Data e passam à próxima mídia sem
aguardar o commit. A confirmação do relatório espera a gravadora.
O coordenador limita a 256 as finalizações de arquivos em trânsito.

Análises têm fila persistente. Classificações, inventário e pedidos
administrativos passam pela gravadora em memória. A API aguarda o
resultado de transações que precisam confirmar o commit antes de
responder. Aprovações e exportações preservam as transações atuais,
que podem ocupar a gravadora enquanto publicam arquivos. Elas não
são reexecutadas automaticamente após reinício.

## Retomada do TESTE

O TESTE guarda seu inventário e os resultados confirmados em
`test-checkpoints/<id>` no volume Data. Após reiniciar, reaproveita
o inventário da mesma execução e compara o fingerprint dos arquivos
concluídos apenas com metadados do sistema de arquivos. Os resultados
persistidos entram no progresso desde a retomada. Arquivos novos ou
alterados voltam para análise. Uma nova execução atualiza o inventário
e lê as regras atuais. O checkpoint é descartado após publicar o
relatório e concluir a tarefa.

Varreduras iniciadas antes dessa versão podem reaproveitar o cache de
SHA-256, mas precisam construir o primeiro checkpoint. Um SHA-256 novo
ainda exige leitura integral para confirmar conteúdo idêntico.

## Hash completo sob demanda

A varredura registra caminho, fingerprint e hash de amostra do início,
meio e fim. O SHA-256 integral é calculado durante a cópia ou quando
uma amostra igual na biblioteca precisa ser confirmada. Na cópia, o
hash é atualizado no mesmo fluxo de leitura da origem. Quando a opção
de verificação está ativa, o app relê a cópia temporária para validá-la.

O painel identifica a amostra separadamente dos SHA-256 integrais.
**Só duplicados** exibe apenas duplicatas confirmadas por hash integral.
Análises e hashes completos de versões anteriores continuam válidos
enquanto o fingerprint do arquivo coincidir.

O TESTE rápido marca candidatos da biblioteca por tamanho e amostra,
sem ler os vídeos inteiros para confirmar duplicatas. SHA-256 completos
já registrados continuam disponíveis para confirmação imediata. Em
**Configuração → Varredura**, marque **Confirmar candidatos por
SHA-256 completo em TESTE** para habilitar a leitura integral na
próxima execução ou nos itens pendentes de uma retomada. Candidatos por
amostra ficam em revisão. A execução operacional mantém a checagem
integral para confirmar candidatos.

Em **Configuração → Varredura → Pastas a ignorar nas origens**, liste
um nome de pasta por linha. A comparação usa o nome inteiro e ignora
maiúsculas e minúsculas. A exclusão vale em qualquer nível das origens,
inclui as subpastas e se aplica à próxima varredura ou retomada.
A lista vazia desativa as exclusões configuradas.

Em **Análise → Fila**, use **Remover da fila** para cancelar
uma tarefa pendente. O histórico registra o cancelamento. Tarefas
em execução continuam até terminar.

## Correspondência com pastas da biblioteca

O scanner compara o título com as pastas existentes. Quando não encontra
nome exato ou com complemento conhecido, consulta as fontes configuradas
em séries ou filmes e compara os nomes alternativos encontrados. A
distância de Levenshtein sugere variações acima de 90% de similaridade.
A lista mostra o tipo de correspondência e a fonte em TESTE e na revisão.
A pasta mais bem classificada pode preencher a sugestão. As regras
aprendidas têm prioridade e a sugestão de pasta não aprova cópias.

As consultas são guardadas no SQLite de Data por provedor, título
normalizado e tipo. Resultados positivos duram sete dias e buscas
válidas sem resultado, seis horas. Falhas de rede e de API não são
armazenadas como ausência. A busca de pastas usa somente fontes
habilitadas na ordem salva, parando na primeira que encontrar uma
pasta correspondente.

A varredura encaminha primeiro arquivos sem candidato na biblioteca.
A verificação integral dos candidatos por amostra acontece na etapa
**Verificando candidatos na biblioteca**, depois de concluir o
encaminhamento dos novos. Cópias automáticas autorizadas nessa
primeira etapa são publicadas antes da segunda. Cópias idênticas
já presentes são registradas sem nova cópia. O TESTE rápido continua
marcando candidatos para revisão sem ler os vídeos inteiros.

## Logs da biblioteca

A aba **Logs** abre com o filtro **Novas adições**. Informe o número de
uma varredura e filtre por anime, caminho ou regra. Também é possível
abrir **Ver logs** no histórico. Cópias, duplicatas e conflitos usam
cores e rótulos próprios. Cópias previstas são consultáveis pelo filtro
de TESTE. Operações manuais são identificadas separadamente. Registros
de versões anteriores continuam consultáveis sem número de varredura.

A coluna **Status** separa **Novo**, **Substituído**, **Esperando
análise**, **Aguardando revisão**, **Não copiado**, **Já na biblioteca**,
**Conflito** e **Previsto em TESTE**. Os estados descrevem o resultado
daquela execução. **Substituído** exige um registro de sobrescrita e está
reservado para esse caso. A política de cópia continua sem sobrescrever
episódios existentes.

O **Início** mostra as dez últimas cópias realmente adicionadas à
biblioteca. Progresso, fila, prévia de TESTE, histórico e busca dos
arquivos analisados ficam na aba **Análise**.

O TESTE rápido trata tamanho e amostras iguais como **Já na biblioteca
por amostra**, sem enviar o item para revisão. A confirmação do conteúdo
inteiro continua disponível e é usada na operação real. Um par com
numeração compatível pode guardar a pasta, a temporada e um exemplo
de nome no SQLite. Essas observações preenchem sugestões de episódios
novos, preservando regras explícitas e sem autorizar cópias por si só.

A seleção em **Classificação** permanece durante a atualização do painel. Ao
salvar, o formulário exibe a decisão registrada imediatamente. O resultado
estimado e o destino são recalculados na próxima varredura. **Deixar para
revisão** retira a decisão manual.

Em **Classificação**, use **Ignorar este arquivo** para registrar uma exclusão
pelo caminho relativo à origem. **Ignorar a pasta de origem e suas subpastas**
aplica a exclusão à pasta inteira nessa origem. Em **Inclusões e exclusões**,
use **Remover da lista de ignorados** para desfazer e execute nova varredura.
A exclusão não remove nada da origem nem da biblioteca. As regras manuais
por nome de pasta continuam configuráveis em **Configuração → Varredura**.

A aba **Triagem** separa possíveis animes (episódios e especiais), possíveis
filmes e itens indefinidos, inclusive nos resultados de TESTE. A decisão
manual tem prioridade. Na ausência dela, a indicação usa os dados da
varredura e sinais do nome do arquivo, como numeração de episódio, marcador
de filme e ano. A seção sugerida não aprova a cópia.

Em **Triagem**, a aba **Animes** abre primeiro. As abas **Filmes**,
**Outros** e **Inclusões e exclusões** têm listas próprias. A aba
selecionada permanece aberta quando o painel atualiza os dados.

Em **Configuração → Regras e sugestões**, veja regras ensinadas e padrões
observados, com exemplos e indicação da qualidade da correspondência.
Regras observadas são agrupadas por título, grupo de lançamento e temporada
de origem. Sugestões com destinos conflitantes permanecem para revisão.
É possível editar o nome, a temporada e a pasta de destino, inclusive
usar **Season 01** para episódios de **S01**. Excluir uma regra registra
a rejeição no SQLite e impede que ela reapareça automaticamente.

Com TESTE desativado, **Ativar e aplicar agora** enfileira uma tarefa
para os arquivos pendentes compatíveis com a regra, mesmo quando a
automação de varredura está desativada. A tarefa verifica a integridade
da origem, a confirmação de legenda e conflitos de destino, e informa
o resultado no histórico. Arquivos novos entram nessa seleção depois
de uma varredura.

Em modo operacional, habilite **Automatically organize confirmed rules**
no chart para aprender e aplicar regras sem cadastrá-las série por série.
O app usa pares idênticos confirmados por SHA-256 ou episódios da mesma
temporada e título no inventário com pelo menos dois números distintos,
pasta única e convenção de nome consistente. Regras geradas são revistas
em cada varredura. Se a evidência ficar ambígua, os arquivos ficam
pendentes. Amostras e numeração absoluta continuam como sugestões.

Em telas estreitas, caminhos e nomes longos quebram linha. Em **Logs**,
os campos de cada evento ficam empilhados para permitir leitura vertical.
No computador, os eventos continuam em uma tabela.

A busca da **Triagem** pesquisa título, arquivo e origem em toda a lista.
Em **Animes**, é possível mostrar episódios novos de uma temporada
existente, temporadas novas de um anime da biblioteca ou possíveis animes
novos. Cada resultado abre os detalhes ao selecionar o título. A busca
e os filtros funcionam também no modo TESTE.

A automação também aprende a temporada a partir de episódios já organizados
manualmente. Para nomes sem marcador de temporada, procura pelo menos dois
episódios do mesmo título e grupo com o mesmo padrão em uma única pasta.
Quando houver variantes, copia apenas se houver uma versão compatível
com o padrão já usado. Conflitos continuam na Triagem.

Com a automação habilitada, o app procura continuidades de títulos que já
existem na biblioteca. O AniDB pode fornecer aliases com temporada
explícita, e o AniList fornece a relação de prequela. A temporada de
origem da relação é ancorada no inventário local. A identificação depende
de uma correspondência inequívoca entre a fonte e a biblioteca.

Em **Substituições**, selecione manualmente versões HEVC menores da
mesma temporada. O worker só publica após testar os codecs, os arquivos
e a integridade da cópia. Conserva o caminho do episódio e um backup
oculto do original na pasta. O espaço ocupado pelo backup só volta
quando o administrador o remover. O modo TESTE bloqueia a substituição.

A automação consulta o AniList para confirmar identidade e aliases antes
de criar pastas de animes novos. Com um endpoint em `AI_BASE_URL`, um
alias em `AI_MODEL` e a credencial opcional em `AI_API_KEY`, o agente
valida a correspondência usando títulos, metadados e candidatos do
inventário. Respostas vagas e divergências ficam para revisão. Pastas
novas usam o Romaji. Uma abreviação que só encurta o título não é
repetida. Um apelido distinto e confirmado pode ser anexado.

Para um episódio sem destino ocupado, o app só considera fontes com
legenda em português confirmada. Compara resolução, HDR e taxa de bits
quando disponíveis, depois áudio japonês e faixas adicionais em
português e inglês. Empates usam o tamanho e uma ordenação estável.
Uma colisão com episódio já presente fica para revisão. As
substituições HEVC continuam manuais.

Em **Configuração → Agente de IA**, use **Testar agente** para validar o
endpoint, a autorização e o formato de resposta com um título fictício.
Funciona com TESTE ativo e não enfileira varreduras nem cópias.
