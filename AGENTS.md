# Instruções do Charts-Extras

- Leia o README da raiz e o README do projeto antes de modificar código.
- Mantenha cada projeto numa pasta própria e os workflows compartilhados
  em `.github/workflows/`. Preserve os contratos consumidos pelo catálogo.
- Execute os testes do projeto e valide imagens e charts antes de atualizar
  a referência do submódulo no catálogo. Use releases SemVer com digest OCI.
- Use somente dados sintéticos nos testes. Mantenha arquivos de credenciais
  fora do Git e use Secrets nos namespaces consumidores.
- Restrinja testes que gravam ou excluem dados a serviços descartáveis.
  Preserve nomes, dados e volumes instalados durante upgrades.
- Registre no projeto os passos de instalação, verificação e migração.
  Para o piloto RAG, use `rag-services/README.md` e
  `rag-services/INSTALACAO.md`. As mudanças do catálogo continuam em sua
  própria memória e mapa.

## Ordem de publicação

1. Atualize o código e o arquivo de versão do projeto.
2. Rode os testes e publique a branch. Crie uma tag anotada
   `<projeto>-vX.Y.Z` e publique a tag.
3. Acompanhe a CI e valide a imagem publicada para a arquitetura alvo.
4. Só então atualize o ponteiro de `.extras` e o digest no chart.
