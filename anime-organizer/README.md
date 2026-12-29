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
