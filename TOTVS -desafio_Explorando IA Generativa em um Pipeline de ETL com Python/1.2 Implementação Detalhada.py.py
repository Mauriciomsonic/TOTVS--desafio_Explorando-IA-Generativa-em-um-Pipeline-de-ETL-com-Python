"""
Módulo de Extração ETL com Fallback Resiliente
Autor: Code Copilot
Versão: 1.0.0
"""

import random
import time
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Optional, Dict, Any
from enum import Enum
import hashlib
import uuid

# Configuração de logging estruturado
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(name)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger('ETL.Extractor')


class DataSourceType(Enum):
    """Enumeração que identifica a origem dos dados extraídos."""
    API_REAL = "API_REAL"
    FALLBACK_SYNTHETIC = "FALLBACK_SYNTHETIC"
    FALLBACK_CACHE = "FALLBACK_CACHE"


class ExtractionStatus(Enum):
    """Status possíveis da extração."""
    SUCCESS = "SUCCESS"
    PARTIAL = "PARTIAL"
    FALLBACK_ACTIVATED = "FALLBACK_ACTIVATED"
    FAILED = "FAILED"


@dataclass
class ExtractionMetadata:
    """
    Metadados da extração para rastreabilidade e auditoria.
    
    Attributes:
        extraction_id: Identificador único da extração
        source_type: Tipo da fonte de dados utilizada
        status: Status final da extração
        timestamp_start: Início do processo
        timestamp_end: Fim do processo
        records_count: Quantidade de registros extraídos
        retry_attempts: Número de tentativas realizadas
        error_messages: Lista de erros ocorridos
    """
    extraction_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    source_type: DataSourceType = DataSourceType.API_REAL
    status: ExtractionStatus = ExtractionStatus.SUCCESS
    timestamp_start: datetime = field(default_factory=datetime.now)
    timestamp_end: Optional[datetime] = None
    records_count: int = 0
    retry_attempts: int = 0
    error_messages: List[str] = field(default_factory=list)
    
    def to_dict(self) -> Dict[str, Any]:
        """Converte metadata para dicionário serializável."""
        return {
            "extraction_id": self.extraction_id,
            "source_type": self.source_type.value,
            "status": self.status.value,
            "timestamp_start": self.timestamp_start.isoformat(),
            "timestamp_end": self.timestamp_end.isoformat() if self.timestamp_end else None,
            "records_count": self.records_count,
            "retry_attempts": self.retry_attempts,
            "error_messages": self.error_messages,
            "is_synthetic_data": self.source_type != DataSourceType.API_REAL
        }


@dataclass
class User:
    """
    Modelo de dados do usuário.
    
    Attributes:
        id: Identificador único do usuário
        name: Nome completo
        email: Endereço de email
        department: Departamento/setor
        role: Cargo/função
        is_active: Status de atividade
        created_at: Data de criação do registro
        _synthetic: Flag interno indicando se é dado sintético
    """
    id: int
    name: str
    email: str
    department: str
    role: str
    is_active: bool
    created_at: datetime
    _synthetic: bool = False  # Flag para identificar dados gerados
    
    def to_dict(self) -> Dict[str, Any]:
        """Converte usuário para dicionário."""
        return {
            "id": self.id,
            "name": self.name,
            "email": self.email,
            "department": self.department,
            "role": self.role,
            "is_active": self.is_active,
            "created_at": self.created_at.isoformat(),
            "_metadata": {
                "is_synthetic": self._synthetic,
                "checksum": self._generate_checksum()
            }
        }
    
    def _generate_checksum(self) -> str:
        """Gera checksum para validação de integridade."""
        data = f"{self.id}{self.name}{self.email}{self.department}"
        return hashlib.md5(data.encode()).hexdigest()[:8]


class APIConnectionError(Exception):
    """Exceção customizada para falhas de conexão com API."""
    pass


class DataExtractor:
    """
    Classe responsável pela extração de dados com suporte a fallback.
    
    Esta classe implementa uma estratégia de extração resiliente que:
    1. Tenta conectar-se à fonte primária (API)
    2. Aplica política de retry em caso de falhas transitórias
    3. Ativa fallback automático quando a fonte está indisponível
    4. Registra metadados completos para auditoria
    
    Attributes:
        api_base_url: URL base da API
        max_retries: Número máximo de tentativas
        timeout_seconds: Timeout para requisições
        retry_delay_seconds: Intervalo entre tentativas
    """
    
    # Dados para fallback - Usuários fictícios pré-definidos
    FALLBACK_USERS_POOL = [
        {"name": "Ana Carolina Silva", "department": "Engenharia", "role": "Tech Lead"},
        {"name": "Bruno Oliveira Santos", "department": "Produto", "role": "Product Manager"},
        {"name": "Carla Rodrigues Lima", "department": "Data Science", "role": "Data Engineer"},
        {"name": "Daniel Ferreira Costa", "department": "DevOps", "role": "SRE Engineer"},
        {"name": "Elena Martins Souza", "department": "Engenharia", "role": "Backend Developer"},
        {"name": "Felipe Almeida Nunes", "department": "Engenharia", "role": "Frontend Developer"},
        {"name": "Gabriela Castro Dias", "department": "QA", "role": "QA Analyst"},
        {"name": "Henrique Barbosa Reis", "department": "Arquitetura", "role": "Solution Architect"},
        {"name": "Isabela Moreira Gomes", "department": "Segurança", "role": "Security Analyst"},
        {"name": "João Pedro Nascimento", "department": "Engenharia", "role": "Full Stack Developer"},
    ]
    
    DEPARTMENTS = ["Engenharia", "Produto", "Data Science", "DevOps", "QA", "Arquitetura", "Segurança"]
    ROLES = ["Developer", "Senior Developer", "Tech Lead", "Manager", "Analyst", "Engineer", "Architect"]
    
    def __init__(
        self,
        api_base_url: str = "https://api.example.com/v1",
        max_retries: int = 3,
        timeout_seconds: int = 5,
        retry_delay_seconds: float = 1.5
    ):
        self.api_base_url = api_base_url
        self.max_retries = max_retries
        self.timeout_seconds = timeout_seconds
        self.retry_delay_seconds = retry_delay_seconds
        self.metadata = ExtractionMetadata()
        
        logger.info(f"DataExtractor inicializado | URL: {api_base_url} | Max Retries: {max_retries}")
    
    def extract(self, record_count: int = 50) -> tuple[List[User], ExtractionMetadata]:
        """
        Método principal de extração com fallback automático.
        
        Args:
            record_count: Número de registros a extrair
            
        Returns:
            Tupla contendo lista de usuários e metadados da extração
        """
        self.metadata.timestamp_start = datetime.now()
        logger.info(f"Iniciando extração | ID: {self.metadata.extraction_id} | Records: {record_count}")
        
        users: List[User] = []
        
        try:
            # ETAPA 1: Verificar disponibilidade da fonte primária
            if self._check_api_health():
                logger.info("API disponível - Iniciando extração da fonte primária")
                users = self._extract_from_api(record_count)
                self.metadata.source_type = DataSourceType.API_REAL
                self.metadata.status = ExtractionStatus.SUCCESS
            else:
                raise APIConnectionError("API Health Check falhou")
                
        except APIConnectionError as e:
            logger.warning(f"Fonte primária indisponível: {e}")
            self.metadata.error_messages.append(str(e))
            
            # ETAPA 2: Ativar estratégia de fallback
            users = self._activate_fallback(record_count)
            
        except Exception as e:
            logger.error(f"Erro inesperado na extração: {e}")
            self.metadata.error_messages.append(f"Unexpected error: {str(e)}")
            self.metadata.status = ExtractionStatus.FAILED
            
        finally:
            self.metadata.timestamp_end = datetime.now()
            self.metadata.records_count = len(users)
            
            duration = (self.metadata.timestamp_end - self.metadata.timestamp_start).total_seconds()
            logger.info(
                f"Extração finalizada | Status: {self.metadata.status.value} | "
                f"Records: {len(users)} | Duration: {duration:.2f}s | "
                f"Source: {self.metadata.source_type.value}"
            )
        
        return users, self.metadata
    
    def _check_api_health(self) -> bool:
        """
        Verifica a disponibilidade da API através de health check.
        
        Sinais de indisponibilidade detectados:
        - Timeout na conexão
        - Status HTTP 5xx (erros de servidor)
        - Status HTTP 429 (rate limiting)
        - Exceções de rede (DNS, SSL, etc.)
        
        Returns:
            True se API disponível, False caso contrário
        """
        logger.debug(f"Executando health check: {self.api_base_url}/health")
        
        # Simulação: 30% de chance de falha para demonstração
        # Em produção, aqui seria uma chamada HTTP real
        simulated_available = random.random() > 0.3
        
        if not simulated_available:
            logger.warning("Health check falhou - API indisponível")
            return False
        
        logger.debug("Health check bem-sucedido")
        return True
    
    def _extract_from_api(self, record_count: int) -> List[User]:
        """
        Extrai dados da API com política de retry.
        
        Implementa exponential backoff para retentativas:
        - 1ª tentativa: imediata
        - 2ª tentativa: aguarda 1.5s
        - 3ª tentativa: aguarda 3.0s
        
        Args:
            record_count: Número de registros solicitados
            
        Returns:
            Lista de usuários extraídos
            
        Raises:
            APIConnectionError: Se todas as tentativas falharem
        """
        for attempt in range(1, self.max_retries + 1):
            try:
                logger.info(f"Tentativa {attempt}/{self.max_retries} de extração da API")
                self.metadata.retry_attempts = attempt
                
                # Simulação de chamada à API
                # Em produção: response = requests.get(f"{self.api_base_url}/users", timeout=self.timeout_seconds)
                
                # Simulando sucesso após health check aprovado
                users = self._simulate_api_response(record_count)
                
                logger.info(f"Extração da API bem-sucedida | {len(users)} registros")
                return users
                
            except Exception as e:
                delay = self.retry_delay_seconds * attempt
                logger.warning(f"Tentativa {attempt} falhou: {e} | Aguardando {delay}s")
                
                if attempt < self.max_retries:
                    time.sleep(delay)
                else:
                    raise APIConnectionError(f"Todas as {self.max_retries} tentativas falharam")
        
        return []
    
    def _simulate_api_response(self, count: int) -> List[User]:
        """
        Simula resposta da API (apenas para demonstração).
        Em ambiente real, processaria o JSON da resposta HTTP.
        """
        users = []
        for i in range(count):
            user = User(
                id=1000 + i,
                name=f"Usuário Real {i+1}",
                email=f"user{i+1}@empresa.com.br",
                department=random.choice(self.DEPARTMENTS),
                role=random.choice(self.ROLES),
                is_active=random.random() > 0.1,
                created_at=datetime.now(),
                _synthetic=False
            )
            users.append(user)
        return users
    
    def _activate_fallback(self, record_count: int) -> List[User]:
        """
        Ativa a estratégia de fallback para geração de dados sintéticos.
        
        Estratégias disponíveis (em ordem de prioridade):
        1. Cache local (se disponível e não expirado)
        2. Dados sintéticos gerados algoritmicamente
        
        Args:
            record_count: Número de registros a gerar
            
        Returns:
            Lista de usuários sintéticos
        """
        logger.warning("=" * 60)
        logger.warning("FALLBACK ATIVADO - Gerando dados sintéticos")
        logger.warning("=" * 60)
        
        self.metadata.status = ExtractionStatus.FALLBACK_ACTIVATED
        
        # Tentativa 1: Verificar cache local
        cached_data = self._check_local_cache()
        if cached_data:
            logger.info("Utilizando dados do cache local")
            self.metadata.source_type = DataSourceType.FALLBACK_CACHE
            return cached_data[:record_count]
        
        # Tentativa 2: Gerar dados sintéticos
        logger.info(f"Gerando {record_count} registros sintéticos")
        self.metadata.source_type = DataSourceType.FALLBACK_SYNTHETIC
        
        return self._generate_synthetic_users(record_count)
    
    def _check_local_cache(self) -> Optional[List[User]]:
        """
        Verifica disponibilidade de cache local.
        
        Em produção, verificaria:
        - Existência do arquivo de cache
        - Validade temporal (TTL)
        - Integridade dos dados
        
        Returns:
            Lista de usuários do cache ou None se indisponível
        """
        # Simulação: cache indisponível para demonstrar geração sintética
        logger.debug("Cache local não disponível ou expirado")
        return None
    
    def _generate_synthetic_users(self, count: int) -> List[User]:
        """
        Gera usuários sintéticos com dados realistas.
        
        Características dos dados gerados:
        - IDs negativos (para diferenciação clara)
        - Flag _synthetic = True
        - Emails com domínio @synthetic.local
        - Distribuição realista de departamentos e cargos
        
        Args:
            count: Número de usuários a gerar
            
        Returns:
            Lista de usuários sintéticos
        """
        synthetic_users: List[User] = []
        
        # Domínios brasileiros fictícios para variação
        email_domains = ["synthetic.local", "teste.interno", "dev.mock"]
        
        for i in range(count):
            # Seleciona base do pool ou gera nome aleatório
            if i < len(self.FALLBACK_USERS_POOL):
                base_user = self.FALLBACK_USERS_POOL[i]
                name = base_user["name"]
                department = base_user["department"]
                role = base_user["role"]
            else:
                # Geração dinâmica para quantidades maiores
                name = self._generate_random_brazilian_name()
                department = random.choice(self.DEPARTMENTS)
                role = random.choice(self.ROLES)
            
            # Gera email baseado no nome
            email_base = name.lower().replace(" ", ".").replace("á", "a").replace("ã", "a")\
                .replace("é", "e").replace("ê", "e").replace("í", "i").replace("ó", "o")\
                .replace("ô", "o").replace("ú", "u").replace("ç", "c")
            email = f"{email_base}@{random.choice(email_domains)}"
            
            user = User(
                id=-(i + 1),  # IDs negativos para dados sintéticos
                name=name,
                email=email,
                department=department,
                role=role,
                is_active=random.random() > 0.15,  # 85% ativos
                created_at=datetime.now(),
                _synthetic=True  # IMPORTANTE: Flag de dado sintético
            )
            
            synthetic_users.append(user)
            
        logger.info(f"Gerados {len(synthetic_users)} usuários sintéticos")
        return synthetic_users
    
    def _generate_random_brazilian_name(self) -> str:
        """Gera nome brasileiro aleatório."""
        first_names = [
            "Lucas", "Pedro", "Gabriel", "Rafael", "Matheus",
            "Julia", "Maria", "Beatriz", "Laura", "Fernanda",
            "Carlos", "André", "Ricardo", "Thiago", "Marcos"
        ]
        last_names = [
            "Silva", "Santos", "Oliveira", "Souza", "Rodrigues",
            "Ferreira", "Almeida", "Pereira", "Lima", "Carvalho",
            "Gomes", "Ribeiro", "Martins", "Araújo", "Monteiro"
        ]
        return f"{random.choice(first_names)} {random.choice(last_names)}"
