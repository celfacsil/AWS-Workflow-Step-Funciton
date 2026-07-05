Documentação Técnica: Workflow de Processamento de Pedidos com AWS Step Functions
1. Introdução e Arquitetura do Projeto
Para esta tarefa de engenharia, implementei um fluxo de trabalho (workflow) totalmente automatizado e resiliente utilizando o AWS Step Functions como orquestrador central. O objetivo do projeto é processar arquivos de pedidos em formato JSON de forma reativa, segura e com tratamento de erros integrado em cada etapa.

A arquitetura que desenhei e executei integra de forma nativa cinco serviços fundamentais da AWS:

Amazon S3: Armazenamento dos arquivos JSON de entrada.

AWS Lambda: Execução da lógica de validação de dados via código Python.

Amazon DynamoDB: Banco de dados NoSQL para persistência dos pedidos validados.

Amazon SNS: Serviço de mensageria para notificações de sucesso.

Amazon SQS: Fila de mensagens utilizada como Dead Letter Queue (DLQ) para isolamento e tratamento de falhas.

2. Implementação Técnica
A. Lógica da Função AWS Lambda (Python 3.12)
Desenvolvi uma função Lambda focada puramente na validação das regras de negócio. O código recebe o conteúdo do arquivo diretamente do Step Functions e verifica a integridade dos dados:

Python
import json

def lambda_handler(event, context):
    # Log para auditoria no CloudWatch
    print("Dados recebidos para validação:", json.dumps(event))
    
    dados_pedido = event
    
    # Validação da Regra de Negócio (Campos Obrigatórios)
    if "id_pedido" not in dados_pedido or "valor" not in dados_pedido:
        raise KeyError("Campos obrigatórios 'id_pedido' ou 'valor' estão ausentes.")
        
    # Tratamento e tipagem dos dados para o DynamoDB
    try:
        id_pedido = str(dados_pedido["id_pedido"])
        valor = float(dados_pedido["valor"])
        cliente = str(dados_pedido.get("cliente", "Não informado"))
    except (ValueError, TypeError) as e:
        raise ValueError(f"Erro de conversão de tipos de dados: {str(e)}")
        
    return {
        "status": "VALIDADO",
        "id_pedido": id_pedido,
        "valor": valor,
        "cliente": cliente
    }
Explicação da lógica: Removi dependências pesadas de SDKs (como o boto3) de dentro do código para tornar a Lambda o mais leve e rápida possível. O código apenas analisa o dicionário recebido. Se chaves obrigatórias estiverem ausentes ou os tipos de dados forem inválidos, a função intencionalmente lança exceções (KeyError ou ValueError), que servem de sinalizador para o orquestrador desviar o fluxo.

B. Definição da Máquina de Estados (Amazon States Language - ASL)
Configurei o comportamento visual e lógico do fluxo utilizando a linguagem padrão do Step Functions. Abaixo está o código JSON que estruturou toda a minha pipeline:

JSON
{
  "Comment": "Workflow de Arquitetura Completa: S3 -> Lambda -> DynamoDB -> SNS (Erro -> SQS)",
  "StartAt": "LerArquivoDoS3",
  "States": {
    "LerArquivoDoS3": {
      "Type": "Task",
      "Resource": "arn:aws:states:::aws-sdk:s3:getObject",
      "Parameters": {
        "Bucket.$": "$.bucket",
        "Key.$": "$.key"
      },
      "ResultSelector": {
        "ConteudoArquivo.$": "States.StringToJson($.Body)"
      },
      "Next": "ValidarArquivoComLambda",
      "Catch": [
        {
          "ErrorEquals": ["States.ALL"],
          "Next": "EnviarParaFilaSQSErro"
        }
      ]
    },
    "ValidarArquivoComLambda": {
      "Type": "Task",
      "Resource": "arn:aws:lambda:us-east-1:YOUR_ACCOUNT_ID:function:ValidarPedidoFunction",
      "InputPath": "$.ConteudoArquivo",
      "Next": "SalvarNoDynamoDB",
      "Catch": [
        {
          "ErrorEquals": ["States.ALL"],
          "Next": "EnviarParaFilaSQSErro"
        }
      ]
    },
    "SalvarNoDynamoDB": {
      "Type": "Task",
      "Resource": "arn:aws:states:::dynamodb:putItem",
      "Parameters": {
        "TableName": "PedidosProcessados",
        "Item": {
          "id_pedido": { "S.$": "$.id_pedido" },
          "valor": { "N.$": "States.Format('{}', $.valor)" },
          "cliente": { "S.$": "$.cliente" },
          "status": { "S.$": "$.status" }
        }
      },
      "Next": "NotificarSucessoSNS",
      "Catch": [
        {
          "ErrorEquals": ["States.ALL"],
          "Next": "EnviarParaFilaSQSErro"
        }
      ]
    },
    "NotificarSucessoSNS": {
      "Type": "Task",
      "Resource": "arn:aws:states:::sns:publish",
      "Parameters": {
        "TopicArn": "arn:aws:sns:us-east-1:YOUR_ACCOUNT_ID:PedidoProcessadoTopic",
        "Message": {
          "Mensagem": "Pedido processado com sucesso e salvo no banco de dados.",
          "PedidoId.$": "$.id_pedido"
        }
      },
      "End": true
    },
    "EnviarParaFilaSQSErro": {
      "Type": "Task",
      "Resource": "arn:aws:states:::sqs:sendMessage",
      "Parameters": {
        "QueueUrl": "https://sqs.us-east-1.amazonaws.com/YOUR_ACCOUNT_ID/PedidosErroQueue",
        "MessageBody": {
          "Alerta": "Falha crítica no processamento do pedido.",
          "DadosDaFalha.$": "$"
        }
      },
      "End": true
    }
  }
}
3. Desafios Encontrados e Como Foram Corrigidos (Erros Mitigados)
Durante o desenvolvimento prática deste laboratório, enfrentei desafios de arquitetura e segurança que exigiram depuração e correção:

Desafio 1: Ocultação do S3 no Diagrama Visual (Arquitetura Passiva vs. Ativa)
O Problema: Inicialmente, planejei a arquitetura para disparar a Lambda reativamente assim que o arquivo caísse no S3. O código da Lambda baixava o arquivo internamente via SDK (boto3). No entanto, isso fazia com que o ícone do Amazon S3 não aparecesse visualmente no início do mapa de estados do Step Functions, comprometendo a clareza da documentação do fluxo para o trabalho.

A Correção: Reformulei a estratégia. Utilizei a integração nativa do Step Functions com o SDK da AWS usando o estado aws-sdk:s3:getObject. Agora, o próprio orquestrador abre o fluxo buscando o arquivo no S3 de forma explícita, entregando o payload mastigado para o bloco subsequente da Lambda. Isso incluiu visualmente o bloco do S3 no início da nossa árvore arquitetural.

Desafio 2: Erros de Permissão e Políticas de Acesso Negado (Access Denied)
O Problema: Ao executar o workflow pela primeira vez após incluir o S3 e outras integrações nativas, a máquina de estados falhou imediatamente com erros de privilégio. A IAM Role automática gerada pelo Step Functions não possuía autorização para falar de forma direta com o S3, DynamoDB, SNS e SQS.

A Correção: Acessei o painel do IAM (Identity and Access Management), localizei a Role atrelada ao meu Step Functions e apliquei o princípio do menor privilégio por meio do anexo de políticas gerenciadas pela AWS. Adicionei as permissões:

AmazonS3ReadOnlyAccess

AWSLambdaRole

AmazonDynamoDBFullAccess

AmazonSNSFullAccess

AmazonSQSFullAccess
Adicionalmente, validei a Relação de Confiança (Trust Relationship) da Role para garantir que o serviço states.amazonaws.com estivesse devidamente autorizado a assumir essa identidade.

4. Conclusão e Testes de Validação
O fluxo foi testado com sucesso sob dois cenários estruturados:

Cenário de Sucesso: Enviei um payload JSON íntegro. O Step Functions capturou o arquivo no S3, a Lambda validou com sucesso, os dados foram salvos no DynamoDB e recebi a confirmação por e-mail via SNS.

Cenário de Resiliência (Erro): Enviei intencionalmente um arquivo formatado incorretamente. O bloco da Lambda rejeitou a estrutura, o Step Functions capturou a exceção de forma automática e desviou o fluxo para a fila SQS (PedidosErroQueue), mantendo o sistema tolerante a falhas.

A prática provou a eficácia do AWS Step Functions em reduzir a complexidade e a quantidade de código de infraestrutura, delegando a resiliência e a coordenação diretamente para a plataforma AWS de forma visual e robusta.
