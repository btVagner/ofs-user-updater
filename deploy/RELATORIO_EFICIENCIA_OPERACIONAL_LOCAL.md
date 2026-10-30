# Relatório Eficiencia Operacional — análise e implementação local

Data: 30/10/2026. Escopo: código e validação local com dados fictícios. Após o usuário
informar que a opção não aparecia em Perfis, a nova permissão foi cadastrada e
validada no MySQL local. Após uma falha real, foram feitas consultas mínimas de
leitura ao OFS para diagnóstico e validação da abrangência autorizada. Não houve
publicação, concessão a perfis ou alteração de dados operacionais no OFS.

## Comportamento implementado

- Card separado na central `/ofs/relatorios` quando o painel está montado sob `/ofs`.
- Uma tela: `/ofs/relatorios/eficiencia-operacional`.
- Botões Selecionar Casa Cliente, Selecionar Redes e Limpar seleção.
- Cada botão de modalidade seleciona todos os tipos daquela categoria cadastrados
  como ativos em `ofs_activity_type_map`, acrescidos dos seis B2B Helix na opção
  Casa Cliente; é possível desmarcar tipos individualmente.
- Trocar de modalidade substitui a seleção e troca as colunas automaticamente.
- Casa Cliente seleciona `category=customer_home` e os seis tipos B2B Helix já
  existentes no relatório geral. Os dois grupos aparecem separados e cada tipo
  pode ser marcado/desmarcado; limpar a seleção permite escolher somente Casa
  Cliente, somente Helix ou uma combinação. Tipos internos ficam excluídos.
  Este alcance foi confirmado pelo usuário durante a implementação.
- Redes usa exclusivamente `category=redes`.
- O período continua obrigatório e representa a data de agendamento da atividade,
  conforme os relatórios atuais. Atividades sem data não entram nesta versão.
- Todos os status retornados pelo OFS são aceitos, inclusive valores novos que não
  estejam na lista de status conhecida do painel.
- Não há seleção de técnico/recurso na tela nem exclusão por cadastro local,
  tipo/status de recurso, bucket ou estado. A API recebe a abrangência fixa
  `resources=02` e `includeChildren=all`: Matriz VERO e todos os descendentes.
  Essa abrangência foi expressamente definida pelo usuário após confirmar que
  o OFS exige o parâmetro `resources` e que toda sua operação está abaixo de 02.
- A tela oferece as mesmas colunas do relatório antigo da modalidade, todas
  marcadas inicialmente, com seleção individual e botões Selecionar tudo/Desmarcar
  tudo. O XLSX contém somente os campos escolhidos, na mesma ordem e com as mesmas
  traduções do relatório antigo. São 23 colunas para Casa Cliente e 22
  para Redes sem a permissão de campos extras; com ela, 26 e 25, respectivamente.
- `relatorios.campos_extras` continua controlando nome completo, plano e contrato.
  O backend valida os campos contra a modalidade/permissão; não aceita campos
  extras não autorizados, campos de outra modalidade ou uma seleção vazia.
- Iniciar extração acompanha o processamento e abre o mesmo toast visual dos
  relatórios existentes, com Download XLSX e Descartar extração. Uma extração
  concluída libera o botão para outra execução, mesmo com um toast ainda aberto.

## O que a análise do código encontrou

As três extrações existentes estão registradas em `routes/relatorios_routes.py`:
OS OFS, Redes e Termômetro. Os relatórios OS/Redes usavam a mesma consulta em
`services/ofs_os_report_service.py`, com `resources` obrigatório na validação local
e uma expressão `q` combinando status e tipos. A nova tela não usa esses validadores
nem os iniciadores dos relatórios antigos.

O novo serviço e suas rotas são separados. Apenas formatação, mapas auxiliares,
paginação e geração de XLSX são reaproveitados. O motor compartilhado recebeu
`activity_types_only=False` como opção explícita, mantendo o comportamento antigo
por padrão. Somente o novo iniciador passa `True`.

Exemplo da requisição nova, por dia e página:

```text
GET /rest/ofscCore/v1/activities/
dateFrom=2026-10-30
dateTo=2026-10-30
q=(activityType=='CODIGO_A' OR activityType=='CODIGO_B')
fields=<campos da modalidade>
resources=02
includeChildren=all
includeNonScheduled=false
limit=2000
offset=0
```

Não há filtro de status nem consulta individual por atividade/técnico. O recurso
02 é sempre enviado com todos os descendentes, sem permitir que o payload do
navegador restrinja essa abrangência. Cada resposta com `hasMore=true` avança o offset pela quantidade
recebida. A consulta seguinte recomeça em zero no dia seguinte. As requisições são
sequenciais; há deduplicação por ID e escrita intermediária em disco para não
manter todas as linhas exportadas em memória. A quantidade de chamadas depende
dos dias e das páginas, não da quantidade de técnicos.

Nome/status do técnico vêm dos mapas locais de `relatorios_ofs_resources`.
O ID do técnico retornado serve para enriquecer a linha após a consulta, nunca
para restringir a extração a técnicos selecionados. Se o técnico estiver ausente/desatualizado no mapa, a atividade é
mantida, com a indicação já usada pelo sistema: “Técnico não encontrado na base”.
A extração não promete completar um nome que não esteja nessa base auxiliar.

## Limites da integração que ainda precisam de evidência real

1. **Diagnóstico confirmado no OFS real:** a consulta sem recursos devolveu HTTP
   400 com `Required query parameter is missing: 'resources'`. O usuário autorizou
   fixar a Matriz VERO 02 com todos os descendentes. A consulta mínima com esse
   escopo devolveu HTTP 200, um item e `hasMore=true`, com o tipo solicitado.
   Uma segunda amostra, também limitada a um registro, usou os mesmos 17 tipos e
   26 campos da tentativa original: HTTP 200, tipo e data correspondentes. Os
   valores das atividades não foram gravados em arquivos nem exibidos no diagnóstico.
   Isso comprova a aceitação desse formato, sem substituir a conferência dos
   totais de uma extração completa.
2. A API pode retornar resultados com atraso de indexação em filtros por tipo.
   Resultado vazio não prova ausência de atividades recém-criadas/alteradas.
3. A abrangência também depende do acesso da credencial OFS utilizada. Não se pode
   afirmar cobertura de todo o tenant apenas com um teste simulado ou HTTP 200.
4. O endpoint alternativo `activities/custom-actions/search` não foi adotado:
   documenta limite de 1.000 resultados encontrados e não lista `activityType`
   entre os campos predefinidos pesquisáveis. Não é uma substituição comprovada.
5. Tipos inativos históricos ou atividades sem data exigem definição adicional.
   B2B Helix já está incluído conforme a confirmação do usuário; internas ficam fora.
6. Os jobs seguem o padrão atual de threads locais ao processo. Reinício do servidor
   durante a execução não retoma a extração automaticamente. Os artefatos agora
   pertencem à visita à tela e têm a limpeza automática descrita abaixo.

Fontes oficiais consultadas:

- [Oracle: Get activities](https://docs.oracle.com/en/cloud/saas/field-service/cxfsc/op-rest-ofsccore-v1-activities-get.html)
- [Oracle: Search for activities](https://docs.oracle.com/en/cloud/saas/field-service/cxfsc/op-rest-ofsccore-v1-activities-custom-actions-search-get.html)

## Permissão, acesso e dados

Chave: `relatorios.eficiencia_operacional`.
Descrição exata: **Relatório Eficiencia Operacional**.

O SQL `database/sql/20261030_ofs_efficiency_report_apply.sql` registra a permissão
de forma idempotente. Ele não a concede a nenhum perfil. Também foram preparados
scripts de validação e reversão. O cadastro foi aplicado no MySQL local e
confirmado por uma segunda consulta de validação, sem concessões a perfis.
Quem possui somente a nova permissão consegue abrir a central e o novo relatório,
sem receber acesso ao relatório de OS antigo.

Comando explícito para esse cadastro local (recusa hosts fora de loopback):

```powershell
& ./venv/Scripts/python.exe tools/ofs_efficiency_report_permission.py --apply
& ./venv/Scripts/python.exe tools/ofs_efficiency_report_permission.py --validate
```

Recarregar a tela de Perfis lista a opção `relatorios.eficiencia_operacional` —
Relatório Eficiencia Operacional. A associação ao perfil é uma escolha do
administrador nessa tela. Após salvar a associação, entrar novamente no painel
recarrega as permissões da sessão e permite exibir o card ao usuário autorizado.

As novas rotas verificam autenticação e permissão; ações POST exigem token CSRF.
Status, download e descarte exigem que o job pertença ao usuário conectado.
Remover o acesso a campos extras impede baixar novamente um arquivo com esses
campos. IDs de jobs são validados antes de formar caminhos. Downloads usam
`Cache-Control: private, no-store`. Falhas remotas não são expostas integralmente
ao navegador. Logs de auditoria guardam configuração e totais, não as linhas.
Textos do novo XLSX são gravados como texto literal, incluindo valores iniciados
por `=`, para não transformá-los em fórmulas.

Os artefatos ficam em `instance/reports/eficiencia_operacional`; o intermediário
de linhas é removido ao concluir/falhar, arquivos parciais não são liberados e o
descarte remove o XLSX e seu status. Não há novo fornecedor nem rastreamento.
Esta análise de implementação não é auditoria de publicação nem parecer jurídico.
Antes de eventual publicação, aplicar a skill `revisar-publicacao-br` ao escopo
então autorizado e decidir retenção/acesso operacional.

## Toast, descarte automático e duração dos arquivos temporários

O novo relatório usa as classes de toast compartilhadas, com o mesmo texto das
ações Download XLSX e Descartar extração. O descarte manual exige a confirmação
já usada nos relatórios antigos. Depois do download, o resultado fica consumido
e deixa de aceitar novos downloads; seu arquivo é removido pela limpeza automática.
O processamento dos três relatórios antigos não foi alterado.

Cada visita possui uma identificação própria, vinculada ao usuário, criada antes
de iniciar qualquer extração. A tela renova sua presença a cada 20 segundos.
Sair, fechar a aba ou recarregar dispara `pagehide` e envia uma notificação
autenticada/CSRF ao servidor (`sendBeacon`, com fallback `fetch keepalive`). Essa
notificação encerra a visita e descarta suas extrações, inclusive uma solicitação
cuja resposta de início ainda não tenha chegado ao navegador.

O worker verifica a visita antes de cada página da consulta, antes de gerar o
XLSX e antes de publicar a conclusão. Uma consulta HTTP já em andamento pode
terminar até o timeout configurado, mas não agenda outras páginas e não libera
arquivo para uma visita encerrada. A limpeza respeita arquivos ainda abertos e
repete a exclusão depois que o sistema operacional liberar o arquivo.

O aviso do navegador não é a única garantia: após 120 segundos sem renovação,
a visita expira. Uma rotina no servidor verifica os artefatos a cada 15 segundos,
remove visitas expiradas, arquivos consumidos e órfãos, restrita ao diretório deste
novo relatório. Uma aba não pode renovar ou encerrar a visita de outro usuário;
visitas em abas distintas são independentes. A retomada via sessionStorage foi
removida: voltar à página não restaura toast ou arquivo de uma visita anterior.

Se o servidor estiver desligado, a exclusão física ocorre quando ele iniciar
novamente e executar a limpeza; arquivos temporários não são publicados como
conteúdo estático. O download também exige usuário, permissão e visita ainda ativa.

## Validação local reproduzível

Executar com o banco configurado bloqueado por stub, conforme o runner já existente:

```powershell
& ./venv/Scripts/python.exe tools/test_ofs_repeated_orders_local.py tests -q
```

Prévia isolada e vinculada somente a loopback:

```powershell
& ./venv/Scripts/python.exe tools/preview_ofs_efficiency_report_local.py --port 5098
```

Abrir `http://127.0.0.1:5098/ofs/fixture-session`. A identificação de dados fictícios
permanece visível. O módulo bloqueia o banco e substitui as respostas do OFS
somente nesse processo de prévia; não faz parte da inicialização da aplicação real.

Teste de navegador (Playwright já instalado, ou passar o caminho do pacote como
argumento final):

```powershell
node tests/ofs_efficiency_report_frontend.cjs
```

Evidências ficam em `.impeccable/review/efficiency/` e o XLSX fictício em
`temp_uploads/efficiency-qa/`. O teste confere os três botões, ajuste manual,
troca das colunas exclusivas, datas inválidas, seleção de campos e ausência de
filtros de recursos/status no payload do navegador,
paginação, seleção e desmarcação dos campos, download e descarte no toast,
descarte ao sair, cancelamento ao recarregar e menu mobile. Os testes Python
também cobrem expiração sem aviso do navegador, isolamento entre visitas,
cancelamento durante consulta/geração, arquivos órfãos e repetição de exclusão
quando um arquivo está em uso.

Resultados registrados: 470 testes Python passaram, 10 testes opcionais de MySQL
foram ignorados, 9 subtestes passaram. A verificação mecânica dos arquivos visuais
retornou lista vazia de achados. A revisão visual independente pediu correção do
menu mobile e da mensagem dos jobs com falha; a implementação preserva o sistema
visual já existente, sem substituir seus tokens ou redesenhar outras telas.

A revisão independente marcou os dois ajustes como resolvidos e aprovou, no
escopo visual local, a adição dos grupos Casa Cliente/B2B Helix. A revisão
documental confirmou que os limites e o estado local estão descritos de forma
consistente. Esses pareceres não homologam a integração com o OFS real.

## Ajuste de padronização solicitado pelo usuário

A tela nova passou a carregar somente `css/relatorios.css`, como OS, Redes e
Termômetro. Foram reaproveitados `report-page-shell`, `report-section`,
`resource-type-tabs`/`resource-type-btn`, `activity-type-group-title`, `check-card`
e os botões compartilhados. O arquivo CSS específico da nova tela foi removido;
no CSS comum restam apenas regras de funcionamento/responsividade restritas à
nova rota, sem cores, fontes ou aparência de botões alternativas.

O Termômetro nunca foi removido: card, página e endpoints continuam condicionados
à permissão `relatorios.termometro_acessar`. A sessão fictícia da primeira prévia
não incluía essa permissão; ela foi corrigida para mostrar os quatro relatórios.
Nenhuma permissão real foi alterada. O teste de navegador compara os estilos
computados da nova tela com OS e verifica a abertura do Termômetro na prévia.

## Correção do HTML antigo em cache

A captura enviada pelo usuário mostrava cartões de campos sem checkboxes e o
contador “0 de 0”. O processo local de `app.py` havia sido iniciado antes da
alteração do template; o Flask manteve o HTML antigo em cache enquanto servia o
JavaScript novo. O painel local na porta 5000 foi reiniciado e sua página de login
respondeu HTTP 200. Nenhuma extração foi iniciada nessa verificação.

O runner local direto de `app.py` agora atualiza templates modificados, mantendo
o modo debug desativado. A página do relatório usa `Cache-Control: private,
no-store` e uma versão do arquivo JavaScript no endereço do script. Se um HTML
antigo ainda chegar ao navegador, o script identifica a ausência de controles e
informa que a página precisa ser atualizada, em vez de exibir um contador vazio.

Foram incluídos testes para os checkboxes marcados com e sem a permissão de campos
extras (23/22 e 26/25 campos) e para a reprodução do HTML antigo com o JavaScript
atual. Após a correção do servidor, atualizar a aba com Ctrl+F5 carrega a versão nova.
