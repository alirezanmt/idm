import asyncio, httpx, json, time
from pathlib import Path
from urllib.parse import urlparse
from typing import Iterable

class IDM:

    ''' 
    IDM (Internet Download Manager) class for downloading files using multiple parallel connections. 
    '''

    def __init__(self, urls: Iterable[str], splitter: int = 4, verbose: bool = False) -> None:
        
        self.urls = urls
        self.splitter = splitter
        self.verbose = verbose
        self.response = dict((url, {'error': False, 'data': None}) for url in self.urls)
        self.base_dir = Path(__file__).resolve().parent
        self.retries_number = 4

    async def _download_data(self, url: str, start: int, end: int, chunk_num: int) -> None:
        '''
        Downloads a specific chunk of a file with retry logic.
        '''

        res = None
        headers = {'Range': f'bytes={start}-{end}'}

        for try_ in range(self.retries_number):

            try:
                async with httpx.AsyncClient() as client:
                    res = await client.get(url, headers=headers)
                    res.raise_for_status()
                    self.response[url]['data'][chunk_num] = res

                    if self.verbose:
                        print(f'_download_data: {url[-20:] = }, {chunk_num = }-> \n\r{res.status_code = }, {res.headers["content-length"] = }.\n')

                    return

            except (httpx.ConnectTimeout, httpx.RequestError):

                if try_ < self.retries_number - 1:

                    if self.verbose:
                        print(f'_download_data: {url[-20:] = }, {chunk_num = }-> timeout, retrying...')

                    continue
                
                else:
                    self.response[url]['error'] = True
                    self.response[url]['data'][chunk_num] = res

                    if self.verbose:
                        print(f'_download_data: {url[-20:] = }, {chunk_num = }-> timeout')

                    return

            except Exception as error:

                if self.verbose:
                    print(f'_download_data: {url[-20:] = }, {chunk_num = }-> {error = }.')

                self.response[url]['error'] = True
                self.response[url]['data'][chunk_num] = res
                return
            
    async def _downloader(self, url: str) -> None:
        '''
        Splits a file into chunks and downloads each chunk concurrently.
        '''

        try:
            async with httpx.AsyncClient() as client:
                res = await client.head(url)
                res.raise_for_status()
                _splitter = 1 

                if res.headers.get('Accept-Ranges', None) == 'bytes':
                    _splitter = self.splitter
                
                file_size = int(res.headers['Content-Length'])
                chunk_size = file_size // _splitter
                intervals = tuple((i*chunk_size, min((i*chunk_size) + chunk_size-1, file_size-1)) if i < _splitter-1 else (i*chunk_size, file_size-1) for i in range(0, _splitter))
                self.response[url]['data'] = [None] * _splitter

                if self.verbose:
                    print(f'_downloader: {url[-20:] = }-> \n\r{res.status_code = }, {res.headers["content-type"] = }, {file_size = }.\n')
                    
        except Exception as error:

            if self.verbose:
                print(f'_downloader: {url[-20:] = } -> {error = }\n.')

            self.response[url]['error'] = True

        else:
            tasks = [self._download_data(url, start, end, index) for index, (start, end) in enumerate(intervals)]
            await asyncio.gather(*tasks)
            
    async def _sync_run(self) -> None:
        '''
        Downloads each URL one after another, using multiple connections.
        '''
        
        for url in self.urls:
            task = asyncio.create_task(self._downloader(url), name=url, )
            res = await task

    async def _async_run(self) -> None:
        '''
        Manages concurrent downloading of multiple URLs, each using multiple connections.
        '''
        
        tasks = [asyncio.create_task(self._downloader(url)) for url in self.urls]
        await asyncio.gather(*tasks)

    def show_results(self) -> None:
        '''
        Displays the download status for each URL.
        '''

        for url, res in self.response.items():
            if not res['error']:
                print(f'{url = }-> {res['error'] = }, {sum(int(i.headers["content-length"]) for i in res['data'])} bytes downloaded.')
                
            else:
                print(f'{url = }-> {res['error'] = }.')

    def save_results(self) -> None:
        '''
        Saves the downloaded data to a file in the "downloads" folder.
        '''

        download_folder_path = self.base_dir / 'downloads'
        download_folder_path.mkdir(parents=True, exist_ok=True)
        
        for index, (url, res) in enumerate(self.response.items()):

            if not res['error']:
                parsed_url = urlparse(url)
                file_name = Path(parsed_url.path).name or f"downloaded_file_{index:02d}"
                file_path = download_folder_path / file_name
                
                try:
                    with open(file_path, 'wb') as f:
                        for data in res['data']:
                            f.write(data.content)
                
                except FileNotFoundError as error:
                    if self.verbose:
                        print(f'save_results: {url[-20:] = } -> {file_path = } not found.')
                except Exception as error:
                    if self.verbose:
                        print(f'save_results: {url[-20:] = } -> {error = }\n.')

    def run(self, async_mode: bool = False) -> None:
        '''
        Main entry point to start the download process.
        '''

        if not async_mode:
            asyncio.run(self._sync_run())
        else:
            asyncio.run(self._async_run())

def main() -> None:

    answer = input('Async mode or not? (y/n): ')
    async_mode = True if answer.lower() in ('y', 'yes') else False
    answer = input('Number of connection [1 to 16]: ')
    num = int(answer) if int(answer) <= 16 else 16

    with open('urls.json', 'r') as f:
        urls = json.load(f)['urls']
    
    idm = IDM(urls, splitter=num, verbose=False)
    tic = time.perf_counter()
    idm.run(async_mode=async_mode)
    toc = time.perf_counter()
    print(f'Time: {toc - tic:.2f}')
    idm.show_results()
    idm.save_results()
    
if __name__ == '__main__': 
    main()