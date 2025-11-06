import logging
import random
from abc import ABC, abstractmethod
from asyncio import Semaphore
from typing import Optional, List, Dict, Any, Self, Literal

import aiohttp
import httpx
from aiohttp_socks import ProxyConnector

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)


class AbstractRequest(ABC):

    base_url: str = ""
    headers: Dict[str, Any] = {}

    def __init__(
            self,
            semaphore: Optional[int] = None,
            timeout: float = 600,
            connect: float = 600,
            pool_proxy: List[str] = None
    ):
        self.semaphore = Semaphore(semaphore)
        self.pool_proxy = pool_proxy
        self.timeout = timeout
        self.connect = connect
        self.session = None

    @abstractmethod
    async def __aenter__(self): ...

    @abstractmethod
    async def __aexit__(self, exc_type, exc_val, exc_tb): ...

    @abstractmethod
    async def get(self, url: str, answer: Literal["text", "json", "response"] = "response", **kwargs): ...

    @abstractmethod
    async def post(self, url: str, answer: Literal["text", "json", "response"] = "response", **kwargs): ...

    @abstractmethod
    async def put(self, url: str, answer: Literal["text", "json", "response"] = "response", **kwargs): ...

    @abstractmethod
    async def delete(self, url: str, answer: Literal["text", "json", "response"] = "response", **kwargs): ...

class AiohttpSession(AbstractRequest):

    async def __aenter__(self) -> Self:

        self.session: aiohttp.ClientSession

        if self.pool_proxy:
            proxy = random.choice(self.pool_proxy)
            connector = ProxyConnector.from_url(proxy)
        else:
            connector = aiohttp.TCPConnector(
                limit=100,
                limit_per_host=20,
                verify_ssl=False
            )

        if self.session is None or self.session.closed:

            self.session = aiohttp.ClientSession(
                base_url=self.base_url,
                headers=self.headers,
                timeout=aiohttp.ClientTimeout(total=self.timeout, connect=self.connect),
                connector=connector
            )
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.session and not self.session.closed:
            await self.session.close()
        self.session = None

    @staticmethod
    async def _format_answer(answer: Literal["text", "json", "response"], response: aiohttp.ClientResponse):
        response.raise_for_status()
        if answer == "text":
            return await response.text(encoding="utf-8")
        elif answer == "json":
            return await response.json(encoding="utf-8", content_type=None)
        return response

    async def _make_request(self, method: str, url: str, answer: Literal["text", "json", "response"], **kwargs):
        """Общий метод для всех HTTP методов"""
        if self.semaphore:
            async with self.semaphore:
                async with getattr(self.session, method)(url=url, **kwargs) as resp:
                    logger.debug(f"[{method}][{url}]")
                    return await self._format_answer(answer, resp)
        else:
            async with getattr(self.session, method)(url=url, **kwargs) as resp:
                logger.debug(f"[{method}][{url}]")
                return await self._format_answer(answer, resp)

    async def get(self, url: str, answer: Literal["text", "json", "response"] = "response", **kwargs):
        return await self._make_request('get', url, answer, **kwargs)

    async def post(self, url: str, answer: Literal["text", "json", "response"] = "response", **kwargs):
        return await self._make_request('post', url, answer, **kwargs)

    async def put(self, url: str, answer: Literal["text", "json", "response"] = "response", **kwargs):
        return await self._make_request('put', url, answer, **kwargs)

    async def delete(self, url: str, answer: Literal["text", "json", "response"] = "response", **kwargs):
        return await self._make_request('delete', url, answer, **kwargs)

class HTTPXSession(AbstractRequest):

    async def __aenter__(self) -> Self:
        self.session: httpx.AsyncClient

        if self.session is None or self.session.is_closed:
            proxy = random.choice(self.pool_proxy) if self.pool_proxy else None
            self.session = httpx.AsyncClient(
                follow_redirects=True,
                base_url=self.base_url,
                default_encoding="utf-8",
                headers=self.headers,
                proxy=proxy,
                timeout=httpx.Timeout(timeout=self.timeout, connect=self.connect),
                limits=httpx.Limits(max_connections=100, max_keepalive_connections=20),
                verify=False
            )
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.session and not self.session.is_closed:
            await self.session.aclose()
        self.session = None

    @staticmethod
    def _format_answer(answer: Literal["text", "json", "response"], response: httpx.Response):
        response.raise_for_status()
        if answer == "text":
            return response.text
        elif answer == "json":
            return response.json(encoding="utf-8", content_type=None)
        return response

    async def _make_request(self, method: str, url: str, answer: Literal["text", "json", "response"], **kwargs):
        """Общий метод для всех HTTP методов"""
        if self.semaphore:
            async with self.semaphore:
                response = await getattr(self.session, method)(url=url, **kwargs)
                logger.debug(f"[{method}][{url}]")
                return self._format_answer(answer, response)
        else:
            response = await getattr(self.session, method)(url=url, **kwargs)
            logger.debug(f"[{method}][{url}]")
            return self._format_answer(answer, response)

    async def get(self, url: str, answer: Literal["text", "json", "response"] = "response", **kwargs):
        return await self._make_request('get', url, answer, **kwargs)

    async def post(self, url: str, answer: Literal["text", "json", "response"] = "response", **kwargs):
        return await self._make_request('post', url, answer, **kwargs)

    async def put(self, url: str, answer: Literal["text", "json", "response"] = "response", **kwargs):
        return await self._make_request('put', url, answer, **kwargs)

    async def delete(self, url: str, answer: Literal["text", "json", "response"] = "response", **kwargs):
        return await self._make_request('delete', url, answer, **kwargs)
