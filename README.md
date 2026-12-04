## B4 — Testes de integração (TRA-2)

As suítes Kafka desta pasta atuam como produtores de teste: publicam mensagens nos
tópicos de entrada da especificação 6c e consomem as respostas/eventos dos
componentes implantados. A validação dos envelopes e payloads é feita localmente
por `tests/integration/contract_validation.py`; os componentes não são iniciados
nem importados pelo executor de integração.

### Executar

Instale o cliente Kafka e configure, se necessário, as credenciais do Kafka:

```powershell
python -m pip install -r requirements.txt
$env:ODS_TEST_SOURCE_ID = "<source_id de teste cadastrado no ZONES do S1>"
$env:ODS_KAFKA_NUVEM_BOOTSTRAP_SERVERS = "34.66.235.91:9093"
$env:ODS_KAFKA_JETSON_BOOTSTRAP_SERVERS = "172.18.4.56:9093"
python run_integration.py
```

O executor roda a bateria completa primeiro no barramento `nuvem` e depois no
`jetson`. Os dois endereços são obrigatórios para evitar que uma execução use
brokers antigos ou não pretendidos. Configure apenas os endereços de teste do
projeto.

Para Kafka gerenciado com SASL/TLS, configure as variáveis comuns usadas pela
arquitetura:

```powershell
$env:KAFKA_SECURITY_PROTOCOL = "SASL_SSL"
$env:KAFKA_SASL_MECHANISM = "PLAIN"
$env:KAFKA_SASL_USERNAME = "<usuario>"
$env:KAFKA_SASL_PASSWORD = "<senha>"
# Opcional, se o broker exigir uma CA específica:
$env:KAFKA_SSL_CA_LOCATION = "C:\certs\kafka-ca.pem"
```

Os tópicos de entrada e saída devem existir nos dois barramentos e as credenciais
precisam de permissão de escrita/leitura em ambos. O executor não cria tópicos
nem altera configurações dos brokers. `ODS_KAFKA_READY_TIMEOUT_SECONDS` e
`ODS_KAFKA_REPLY_TIMEOUT_SECONDS` ajustam os tempos de espera (padrões: 30 e
45 segundos).

Por segurança, os dois brokers configurados devem ser de teste ou staging,
nunca de produção: os eventos sintéticos de I2/I9/S1 são publicados nos tópicos
compartilhados e podem ser vistos por outros consumidores. O `source_id` do S1
deve ser dedicado aos testes para evitar reset de sessão de uma câmera ativa.
Os testes de comandos S2/S3/P6/P7/S6 usam entradas inválidas conhecidas e esperam
replies de erro para evitar alterações de estado, criação de alertas, movimento
do atuador ou síntese.

### Cobertura

O executor roda as suítes Kafka de I2, I9, P6, P7, S1, S2, S3, S4, S5 e S6. B2 e
I3 são registrados como bloqueados: B2 usa MQTT e não tem contrato Kafka 6c; I3
publica calibração, mas a especificação não define mensagem Kafka de entrada
para iniciar uma calibração. I6 tem uma consulta no contrato, mas o runtime do
workspace não expõe o handler Kafka correspondente. Componentes acionados por
mídia/stream, como I1, I4, I5 e I7, também não podem ser iniciados por uma
mensagem do barramento no contrato atual. Não se inventam comandos para esses
componentes. A suíte P6 faz uma consulta somente de leitura dos cenários
disponíveis e valida os metadados retornados; o teste de replay continua usando
um identificador inexistente para não iniciar reprodução.

Sem `ODS_TEST_SOURCE_ID`, o teste S1 é registrado como `BLOQUEADO` em ambos os
barramentos. A ausência de partição atribuída no tópico de resposta também é
registrada como `BLOQUEADO`, pois impede observar o componente e indica uma
pendência de tópico, ACL ou broker. Problemas de conexão e respostas inválidas
continuam sendo registrados como falhas. O relatório
`results/relatorio_integracao.csv`, na raiz do projeto, inclui a coluna
`Barramento` para distinguir os resultados de `nuvem` e `jetson`; o arquivo não
é ignorado pelo Git e pode ser versionado junto com as alterações do projeto.

Os status da matriz representam somente os testes isolados de cada componente,
nunca homologação ponta a ponta. I8 está `APROVADO` pelos testes locais do
publisher Kafka 2.0 com eventos sintéticos e pelo replay do VER1; este replay
usa detector local no lugar do I1. A1 está `APROVADO` pela suíte isolada e pela
validação local de interoperabilidade do contrato 2.0, sem conexão Kafka. Esses
status não comprovam execução nos brokers B4, inferência com o I1 real nem
ingestão do VER1 no A1.

### Executar como job no Google Cloud

O `Dockerfile` empacota o executor como um Cloud Run Job. O relatório permanece
no container e também pode ser enviado ao Cloud Storage configurando
`ODS_REPORT_GCS_BUCKET`; o objeto `b4/latest.csv` aponta para a execução mais
recente e cada execução recebe um arquivo com timestamp. A autenticação do
Storage usa a service account do job (Application Default Credentials), sem
chave de conta de serviço no container.

Os resultados e erros dos testes de componentes são registrados no CSV; a saída
detalhada do `unittest` não é enviada aos logs do Cloud Run. O Job termina como
concluído quando a coleta e o salvamento/upload do relatório funcionam, mesmo
que algum componente seja reprovado. Falhas nos testes locais do executor ou na
gravação/upload do relatório continuam fazendo a execução terminar com erro.

Para também atualizar `results/relatorio_integracao.csv` no repositório remoto a
cada execução, configure uma Fine-grained Personal Access Token do GitHub com
permissão `Contents: Read and write` apenas no repositório `ods-26-2/b4`.
Armazene-a como uma versão do Secret Manager em `b4-github-token`; não a grave
no código, no CSV nem em variáveis de texto puro do Job. Dê à service account
`b4-runner` acesso `roles/secretmanager.secretAccessor` a esse segredo e
configure o Job:

```powershell
gcloud run jobs update b4-integration --region $env:REGION --update-env-vars "ODS_REPORT_GITHUB_REPOSITORY=ods-26-2/b4,ODS_REPORT_GITHUB_BRANCH=main" --set-secrets "ODS_REPORT_GITHUB_TOKEN=b4-github-token:latest"
```

O branch padrão é `main`. Se a planilha remota já tiver o mesmo conteúdo,
nenhum commit vazio é criado. Falha de autenticação ou de atualização no GitHub
faz a execução sinalizar erro; a cópia enviada ao Cloud Storage permanece
disponível. Cada commit de relatório inclui a indicação de geração automática e
o horário de início da execução no fuso de Brasília (UTC-03:00).

Exemplo de preparação no PowerShell (substitua os valores entre `<...>`):

```powershell
$env:PROJECT_ID = "<projeto-gcp>"
$env:REGION = "<regiao>"
$env:BUCKET = "<bucket-globalmente-unico>"
$env:RUNNER_SERVICE_ACCOUNT = "b4-runner@$env:PROJECT_ID.iam.gserviceaccount.com"
$env:IMAGE = "$env:REGION-docker.pkg.dev/$env:PROJECT_ID/b4/b4:latest"

gcloud config set project $env:PROJECT_ID
gcloud services enable run.googleapis.com artifactregistry.googleapis.com cloudbuild.googleapis.com storage.googleapis.com cloudscheduler.googleapis.com
gcloud artifacts repositories create b4 --repository-format=docker --location=$env:REGION
gcloud storage buckets create "gs://$env:BUCKET" --location=$env:REGION --uniform-bucket-level-access
gcloud iam service-accounts create b4-runner
gcloud storage buckets add-iam-policy-binding "gs://$env:BUCKET" --member="serviceAccount:$env:RUNNER_SERVICE_ACCOUNT" --role="roles/storage.objectUser"
gcloud builds submit --tag $env:IMAGE .
gcloud run jobs deploy b4-integration --image $env:IMAGE --region $env:REGION --service-account $env:RUNNER_SERVICE_ACCOUNT --tasks 1 --parallelism 1 --max-retries 0 --task-timeout 60m --set-env-vars "ODS_KAFKA_NUVEM_BOOTSTRAP_SERVERS=34.66.235.91:9093,ODS_KAFKA_JETSON_BOOTSTRAP_SERVERS=172.18.4.56:9093,ODS_REPORT_GCS_BUCKET=$env:BUCKET"
```

Compartilhe os relatórios concedendo leitura ao grupo Google dos alunos, em vez
de tornar o bucket público:

```powershell
gcloud storage buckets add-iam-policy-binding "gs://$env:BUCKET" --member="group:<grupo-google-dos-alunos>" --role="roles/storage.objectViewer"
```

O endereço `172.18.4.56` é privado. O job não conseguirá alcançar o broker
Jetson pela rede pública padrão do Cloud Run. Antes de executar, configure uma
conexão de rede aprovada (por exemplo, VPN/peering e VPC egress para a VPC com
rota até esse IP) e associe o job a essa VPC. O comando de deploy acima cria o
job, mas não configura essa rota. Valide o acesso aos dois brokers antes de
executar. Se Kafka exigir SASL/TLS, guarde os valores em Secret Manager e
injete-os como variáveis de ambiente do job; não os passe na linha de comando
nem os grave no repositório.

Depois de confirmar a rede, o job pode ser executado manualmente:

```powershell
gcloud run jobs execute b4-integration --region $env:REGION --wait
```

Depois de validar uma execução manual, um exemplo de agendamento a cada seis
horas pode ser criado assim. Mude `SCHEDULE` para escolher outro intervalo:

```powershell
$env:SCHEDULE = "0 */6 * * *"
$env:SCHEDULER_SERVICE_ACCOUNT = "b4-scheduler@$env:PROJECT_ID.iam.gserviceaccount.com"
gcloud iam service-accounts create b4-scheduler
gcloud run jobs add-iam-policy-binding b4-integration --region $env:REGION --member="serviceAccount:$env:SCHEDULER_SERVICE_ACCOUNT" --role="roles/run.invoker"
$env:RUN_URI = "https://run.googleapis.com/v2/projects/$env:PROJECT_ID/locations/$env:REGION/jobs/b4-integration:run"
gcloud scheduler jobs create http b4-schedule --location $env:REGION --schedule $env:SCHEDULE --time-zone "America/Sao_Paulo" --uri $env:RUN_URI --http-method POST --oauth-service-account $env:SCHEDULER_SERVICE_ACCOUNT --oauth-token-scope "https://www.googleapis.com/auth/cloud-platform"
```

Para mudar a frequência depois, use `gcloud scheduler jobs update http
b4-schedule --location $env:REGION --schedule "<novo-cron>"`. Escolha um
intervalo que não se sobreponha à duração medida da execução. Para interromper
o agendamento, pause o job no Cloud Scheduler.
