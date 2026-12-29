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

OCR, provedores de metadados e integração direta com Plex/qBittorrent e
notificações permanecem pendentes. A política de conflitos exige revisão e
preserva a biblioteca. A ordem dos especiais é registrada pelo operador.
