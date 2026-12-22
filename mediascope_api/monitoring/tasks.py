"""
MonitoringTask module
"""
import time
import datetime as dt
import json
import numpy as np
import pandas as pd
from . import catalogs
from . import checks
from ..core import errors
from ..core import net
from ..core import tasks
from ..core import utils


class MonitoringTask:
    """
    Класс для работы с заданиями Monitoring
    """
    task_urls = {
        'monitoring': '/task/monitoring',
        'adsample': '/task/adsample',
    }

    def __new__(cls, settings_filename: str = None, cache_path: str = None, cache_enabled: bool = True,
                username: str = None, passw: str = None, root_url: str = None, client_id: str = None,
                client_secret: str = None, keycloak_url: str = None, check_version: bool = True, *args, **kwargs):
        if not hasattr(cls, 'instance'):
            cls.instance = super(MonitoringTask, cls).__new__(cls, *args)
        return cls.instance

    def __init__(self, settings_filename: str = None, cache_path: str = None, cache_enabled: bool = True,
                 username: str = None, passw: str = None, root_url: str = None, client_id: str = None,
                 client_secret: str = None, keycloak_url: str = None, check_version: bool = True, *args, **kwargs):
        super().__init__(*args, **kwargs)
        if check_version:
            utils.check_version()
        self.network_module = net.MediascopeApiNetwork(settings_filename, cache_path, cache_enabled, username, passw,
                                                       root_url, client_id, client_secret, keycloak_url)
        self.task_builder = tasks.TaskBuilder()
        self.cats = catalogs.MonitoringCats(0, settings_filename, cache_path, cache_enabled, username, passw,
                                             root_url, client_id, client_secret, keycloak_url)
        self.task_checker = checks.MonitoringTaskChecker(self.cats)

    def build_task(self, task_type, task_name='', 
                   ad_filter=None, 
                   ad_issue_filter=None, 
                   ad_slogan_filter=None, 
                   ad_style_filter=None, 
                   ad_type_filter=None, 
                   advertiser_filter=None, 
                   age_restriction_filter=None, 
                   campaign_type_filter=None, 
                   creative_link_filter=None, 
                   date_filter=None, 
                   date_type_filter=None, 
                   distribution_type_filter=None, 
                   geo_filter=None, 
                   image_search_filter=None, 
                   media_carrier_filter=None, 
                   media_filter=None, 
                   outdoor_filter=None, 
                   product_brand_filter=None, 
                   product_category_l1_filter=None, 
                   product_category_l2_filter=None, 
                   product_category_l3_filter=None, 
                   product_category_l4_filter=None, 
                   product_model_filter=None, 
                   product_subbrand_filter=None, 
                   slogan_filter=None, 
                   slices=None, statistics=None, options=None, sortings=None):
        """
        Сформировать задание в JSON формате

        Parameters
        ----------

        task_type : str
            Тип задания, возможные варианты:
            - monitoring

        task_name : str
            Название задания, если не задано - формируется как: пользователь + типа задания + дата/время

        ad_filter : str
            Фильтр по рекламным объявлениям. 

        ad_issue_filter : str
            Фильтр по выпускам рекламы. 

        ad_slogan_filter : str
            Фильтр по слоганам рекламы. 

        ad_style_filter : str
            Фильтр по стилям рекламы. 

        ad_type_filter : str
            Фильтр по типам рекламы. 

        advertiser_filter : str
            Фильтр по рекламодателям. 

        age_restriction_filter : str
            Фильтр по возрастным ограничениям. 

        campaign_type_filter : str
            Фильтр по типам кампаний. 

        creative_link_filter : str
            Фильтр по связям с креативами. 

        date_filter : list of tuples
            Фильтр периода

        date_type_filter : str
            Фильтр по типам дат. 

        distribution_type_filter : str
            Фильтр по типам распространения. 

        geo_filter : str
            Фильтр по географии. 

        image_search_filter : str
            Фильтр по поиску креативов. 

        media_carrier_filter : str
            Фильтр по медиа-носителям. 

        media_filter : str
            Фильтр по медиа. 

        outdoor_filter : str
            Фильтр по наружной рекламе. 

        product_brand_filter : str
            Фильтр по брендам продукции. 

        product_category_l1_filter : str
            Фильтр по категории продукции (уровень 1). 

        product_category_l2_filter : str
            Фильтр по категории продукции (уровень 2). 

        product_category_l3_filter : str
            Фильтр по категории продукции (уровень 3). 

        product_category_l4_filter : str
            Фильтр по категории продукции (уровень 4). 

        product_model_filter : str
            Фильтр по моделям продукции. 

        product_subbrand_filter : str
            Фильтр по суббрендам продукции. 

        slogan_filter : str
            Фильтр по слоганам. 

        slices : list of str
            Список срезов

        statistics : list of str
            Список статистик

        options : dict
            Словарь настроек

        sortings : dict
            Настройки сортировки: словарь, где ключ - название столбца (тип str),
            значение - направление сортировки (тип str), например:
            {"researchDate":"ASC", "RtgPer":"DESC"}

        Returns
        -------
        text : json
            Задание в формате JSON
        """

        if not self.task_checker.check_task(
                task_type=task_type, 
                ad_filter=ad_filter, ad_issue_filter=ad_issue_filter, ad_slogan_filter=ad_slogan_filter, 
                ad_style_filter=ad_style_filter, ad_type_filter=ad_type_filter, advertiser_filter=advertiser_filter, 
                age_restriction_filter=age_restriction_filter, campaign_type_filter=campaign_type_filter, 
                creative_link_filter=creative_link_filter, date_filter=date_filter, date_type_filter=date_type_filter, 
                distribution_type_filter=distribution_type_filter, geo_filter=geo_filter, 
                image_search_filter=image_search_filter, media_carrier_filter=media_carrier_filter, 
                media_filter=media_filter, outdoor_filter=outdoor_filter, product_brand_filter=product_brand_filter, 
                product_category_l1_filter=product_category_l1_filter, product_category_l2_filter=product_category_l2_filter, 
                product_category_l3_filter=product_category_l3_filter, product_category_l4_filter=product_category_l4_filter, 
                product_model_filter=product_model_filter, product_subbrand_filter=product_subbrand_filter, 
                slogan_filter=slogan_filter, slices=slices, statistics=statistics,
                sortings=sortings, kit_id=options.get('kitId', 1)):
            return

        # Собираем JSON
        tsk = {
            "task_type": task_type,
            "statistics": statistics,
            "filter": {}
        }
        # Добавляем фильтры
        self.task_builder.add_range_filter(tsk, date_filter)
        self.task_builder.add_filter(tsk, ad_filter, 'adFilter')
        self.task_builder.add_filter(tsk, ad_issue_filter, 'adIssueFilter')
        self.task_builder.add_filter(tsk, ad_slogan_filter, 'adSloganFilter')
        self.task_builder.add_filter(tsk, ad_style_filter, 'adStyleFilter')
        self.task_builder.add_filter(tsk, ad_type_filter, 'adTypeFilter')
        self.task_builder.add_filter(tsk, advertiser_filter, 'advertiserFilter')
        self.task_builder.add_filter(tsk, age_restriction_filter, 'ageRestrictionFilter')
        self.task_builder.add_filter(tsk, campaign_type_filter, 'campaignTypeFilter')
        self.task_builder.add_filter(tsk, creative_link_filter, 'creativeLinkFilter')
        self.task_builder.add_filter(tsk, date_type_filter, 'dateTypeFilter')
        self.task_builder.add_filter(tsk, distribution_type_filter, 'distributionTypeFilter')
        self.task_builder.add_filter(tsk, geo_filter, 'geoFilter')
        self.task_builder.add_filter(tsk, image_search_filter, 'imageSearchFilter')
        self.task_builder.add_filter(tsk, media_carrier_filter, 'mediaCarrierFilter')
        self.task_builder.add_filter(tsk, media_filter, 'mediaFilter')
        self.task_builder.add_filter(tsk, outdoor_filter, 'outdoorFilter')
        self.task_builder.add_filter(tsk, product_brand_filter, 'productBrandFilter')
        self.task_builder.add_filter(tsk, product_category_l1_filter, 'productCategoryL1Filter')
        self.task_builder.add_filter(tsk, product_category_l2_filter, 'productCategoryL2Filter')
        self.task_builder.add_filter(tsk, product_category_l3_filter, 'productCategoryL3Filter')
        self.task_builder.add_filter(tsk, product_category_l4_filter, 'productCategoryL4Filter')
        self.task_builder.add_filter(tsk, product_model_filter, 'productModelFilter')
        self.task_builder.add_filter(tsk, product_subbrand_filter, 'productSubbrandFilter')
        self.task_builder.add_filter(tsk, slogan_filter, 'sloganFilter')

        self.task_builder.add_slices(tsk, slices)

        # Добавляем сортировку
        self.task_builder.add_sortings(tsk, sortings)

        # добавляем Опции таска
        if options is not None:
            tsk['options'] = options

        if not self.task_checker.check_units_in_task(task_type, tsk):
            return

        # Сохраняем информацию о задании, для последующего сохранения в Excel
        tinfo = {
            'task_name': task_name,
            'task_type': task_type,
            'date_filter': date_filter,
            'ad_filter': ad_filter,
            'ad_issue_filter': ad_issue_filter,
            'ad_slogan_filter': ad_slogan_filter,
            'ad_style_filter': ad_style_filter,
            'ad_type_filter': ad_type_filter,
            'advertiser_filter': advertiser_filter,
            'age_restriction_filter': age_restriction_filter,
            'campaign_type_filter': campaign_type_filter,
            'creative_link_filter': creative_link_filter,
            'date_type_filter': date_type_filter,
            'distribution_type_filter': distribution_type_filter,
            'geo_filter': geo_filter,
            'image_search_filter': image_search_filter,
            'media_carrier_filter': media_carrier_filter,
            'media_filter': media_filter,
            'outdoor_filter': outdoor_filter,
            'product_brand_filter': product_brand_filter,
            'product_category_l1_filter': product_category_l1_filter,
            'product_category_l2_filter': product_category_l2_filter,
            'product_category_l3_filter': product_category_l3_filter,
            'product_category_l4_filter': product_category_l4_filter,
            'product_model_filter': product_model_filter,
            'product_subbrand_filter': product_subbrand_filter,
            'slogan_filter': slogan_filter,
            'slices': slices,
            'statistics': statistics,
            'options': options,
            "sorting": sortings
        }
        self.task_builder.save_report_info(tinfo)
        # Возвращаем JSON
        return json.dumps(tsk)

    def build_monitoring_task(self, task_name='', ad_filter=None, 
                              ad_issue_filter=None, 
                              ad_slogan_filter=None, 
                              ad_style_filter=None, 
                              ad_type_filter=None, 
                              advertiser_filter=None, 
                              age_restriction_filter=None, 
                              campaign_type_filter=None, 
                              creative_link_filter=None, 
                              date_filter=None, 
                              date_type_filter=None, 
                              distribution_type_filter=None, 
                              geo_filter=None, 
                              image_search_filter=None, 
                              media_carrier_filter=None, 
                              media_filter=None, 
                              outdoor_filter=None, 
                              product_brand_filter=None, 
                              product_category_l1_filter=None, 
                              product_category_l2_filter=None, 
                              product_category_l3_filter=None, 
                              product_category_l4_filter=None, 
                              product_model_filter=None, 
                              product_subbrand_filter=None, 
                              slogan_filter=None, slices=None,
                              statistics=None, sortings=None, options=None, ):
        """
        Сформировать задание для отчета Monitoring в JSON формате

        Parameters
        ----------

        task_name : str
            Название задания, если не задано - формируется как: пользователь + типа задания + дата/время

        ad_filter : str
            Фильтр по рекламным объявлениям. 

        ad_issue_filter : str
            Фильтр по выпускам рекламы. 

        ad_slogan_filter : str
            Фильтр по слоганам рекламы. 

        ad_style_filter : str
            Фильтр по стилям рекламы. 

        ad_type_filter : str
            Фильтр по типам рекламы. 

        advertiser_filter : str
            Фильтр по рекламодателям. 

        age_restriction_filter : str
            Фильтр по возрастным ограничениям. 

        campaign_type_filter : str
            Фильтр по типам кампаний. 

        creative_link_filter : str
            Фильтр по связям с креативами. 

        date_filter : list of tuples
            Фильтр периода

        date_type_filter : str
            Фильтр по типам дат. 

        distribution_type_filter : str
            Фильтр по типам распространения. 

        geo_filter : str
            Фильтр по географии. 

        image_search_filter : str
            Фильтр по поиску креативов. 

        media_carrier_filter : str
            Фильтр по медиа-носителям. 

        media_filter : str
            Фильтр по медиа. 

        outdoor_filter : str
            Фильтр по наружной рекламе. 

        product_brand_filter : str
            Фильтр по брендам продукции. 

        product_category_l1_filter : str
            Фильтр по категории продукции (уровень 1). 

        product_category_l2_filter : str
            Фильтр по категории продукции (уровень 2). 

        product_category_l3_filter : str
            Фильтр по категории продукции (уровень 3). 

        product_category_l4_filter : str
            Фильтр по категории продукции (уровень 4). 

        product_model_filter : str
            Фильтр по моделям продукции. 

        product_subbrand_filter : str
            Фильтр по суббрендам продукции. 

        slogan_filter : str
            Фильтр по слоганам. 

        slices : list
            Список срезов

        statistics : list
            Список статистик

        sortings : dict
            Настройки сортировки: словарь, где ключ - название столбца (тип str), значение - направление
            сортировки (тип str), например:
            {"researchDate":"ASC", "RtgPer":"DESC"}

        options : dict
            Словарь настроек

        Returns
        -------
        text : json
            Задание в формате JSON
        """
        return self.build_task(task_type='monitoring', task_name=task_name, ad_filter=ad_filter, ad_issue_filter=ad_issue_filter, ad_slogan_filter=ad_slogan_filter, 
                ad_style_filter=ad_style_filter, ad_type_filter=ad_type_filter, advertiser_filter=advertiser_filter, 
                age_restriction_filter=age_restriction_filter, campaign_type_filter=campaign_type_filter, 
                creative_link_filter=creative_link_filter, date_filter=date_filter, date_type_filter=date_type_filter, 
                distribution_type_filter=distribution_type_filter, geo_filter=geo_filter, 
                image_search_filter=image_search_filter, media_carrier_filter=media_carrier_filter, 
                media_filter=media_filter, outdoor_filter=outdoor_filter, product_brand_filter=product_brand_filter, 
                product_category_l1_filter=product_category_l1_filter, product_category_l2_filter=product_category_l2_filter, 
                product_category_l3_filter=product_category_l3_filter, product_category_l4_filter=product_category_l4_filter, 
                product_model_filter=product_model_filter, product_subbrand_filter=product_subbrand_filter, 
                slogan_filter=slogan_filter,
                slices=slices, statistics=statistics, sortings=sortings, options=options,)
    
    def build_adsample_task(self, task_name='', ad_filter=None, 
                              ad_issue_filter=None, 
                              ad_slogan_filter=None, 
                              ad_style_filter=None, 
                              ad_type_filter=None, 
                              advertiser_filter=None, 
                              age_restriction_filter=None, 
                              campaign_type_filter=None, 
                              creative_link_filter=None, 
                              date_filter=None, 
                              date_type_filter=None, 
                              distribution_type_filter=None, 
                              geo_filter=None, 
                              image_search_filter=None, 
                              media_carrier_filter=None, 
                              media_filter=None, 
                              outdoor_filter=None, 
                              product_brand_filter=None, 
                              product_category_l1_filter=None, 
                              product_category_l2_filter=None, 
                              product_category_l3_filter=None, 
                              product_category_l4_filter=None, 
                              product_model_filter=None, 
                              product_subbrand_filter=None, 
                              slogan_filter=None, slices=None,
                              statistics=None, sortings=None, options=None, ):
        """
        Сформировать задание для отчета Monitoring в JSON формате

        Parameters
        ----------

        task_name : str
            Название задания, если не задано - формируется как: пользователь + типа задания + дата/время

        ad_filter : str
            Фильтр по рекламным объявлениям. 

        ad_issue_filter : str
            Фильтр по выпускам рекламы. 

        ad_slogan_filter : str
            Фильтр по слоганам рекламы. 

        ad_style_filter : str
            Фильтр по стилям рекламы. 

        ad_type_filter : str
            Фильтр по типам рекламы. 

        advertiser_filter : str
            Фильтр по рекламодателям. 

        age_restriction_filter : str
            Фильтр по возрастным ограничениям. 

        campaign_type_filter : str
            Фильтр по типам кампаний. 

        creative_link_filter : str
            Фильтр по связям с креативами. 

        date_filter : list of tuples
            Фильтр периода

        date_type_filter : str
            Фильтр по типам дат. 

        distribution_type_filter : str
            Фильтр по типам распространения. 

        geo_filter : str
            Фильтр по географии. 

        image_search_filter : str
            Фильтр по поиску креативов. 

        media_carrier_filter : str
            Фильтр по медиа-носителям. 

        media_filter : str
            Фильтр по медиа. 

        outdoor_filter : str
            Фильтр по наружной рекламе. 

        product_brand_filter : str
            Фильтр по брендам продукции. 

        product_category_l1_filter : str
            Фильтр по категории продукции (уровень 1). 

        product_category_l2_filter : str
            Фильтр по категории продукции (уровень 2). 

        product_category_l3_filter : str
            Фильтр по категории продукции (уровень 3). 

        product_category_l4_filter : str
            Фильтр по категории продукции (уровень 4). 

        product_model_filter : str
            Фильтр по моделям продукции. 

        product_subbrand_filter : str
            Фильтр по суббрендам продукции. 

        slogan_filter : str
            Фильтр по слоганам. 

        slices : list
            Список срезов

        statistics : list
            Список статистик

        sortings : dict
            Настройки сортировки: словарь, где ключ - название столбца (тип str), значение - направление
            сортировки (тип str), например:
            {"researchDate":"ASC", "RtgPer":"DESC"}

        options : dict
            Словарь настроек

        Returns
        -------
        text : json
            Задание в формате JSON
        """
        return self.build_task(task_type='adsample', task_name=task_name, ad_filter=ad_filter, ad_issue_filter=ad_issue_filter, ad_slogan_filter=ad_slogan_filter, 
                ad_style_filter=ad_style_filter, ad_type_filter=ad_type_filter, advertiser_filter=advertiser_filter, 
                age_restriction_filter=age_restriction_filter, campaign_type_filter=campaign_type_filter, 
                creative_link_filter=creative_link_filter, date_filter=date_filter, date_type_filter=date_type_filter, 
                distribution_type_filter=distribution_type_filter, geo_filter=geo_filter, 
                image_search_filter=image_search_filter, media_carrier_filter=media_carrier_filter, 
                media_filter=media_filter, outdoor_filter=outdoor_filter, product_brand_filter=product_brand_filter, 
                product_category_l1_filter=product_category_l1_filter, product_category_l2_filter=product_category_l2_filter, 
                product_category_l3_filter=product_category_l3_filter, product_category_l4_filter=product_category_l4_filter, 
                product_model_filter=product_model_filter, product_subbrand_filter=product_subbrand_filter, 
                slogan_filter=slogan_filter,
                slices=slices, statistics=statistics, sortings=sortings, options=options,)

    def _send_task(self, task_type, data):
        if data is None:
            return

        if task_type not in self.task_urls:
            return

        try:
            return self.network_module.send_request('post', self.task_urls[task_type], data)
        except errors.BadRequestError as e:
            print(f"Ошибка: {e}")

    def send_task(self, data):
        """
        Отправить задание на расчет

        Parameters
        ----------

        data : str
            Текст задания в JSON формате

        Returns
        -------
        text : json
            Ответ сервера, содержит taskid, который необходим для получения результата

        """
        if data is None:
            print('Задание пустое')
            return
        task_type = json.loads(data)['task_type']
        if task_type not in self.task_urls:
            print(f'Не верно указать тип задания, допустимые значения: {" ,".join(self.task_urls.keys())}')
            return
        return self._send_task(task_type, data)

    def send_monitoring_task(self, data):
        """
        Отправить задание monitoring

        Parameters
        ----------

        data : str
            Текст задания в JSON формате


        Returns
        -------
        text : json
            Ответ сервера, содержит taskid, который необходим для получения результата

        """
        return self._send_task('monitoring', data)
    
    def send_adsample_task(self, data):
        """
        Отправить задание adsample

        Parameters
        ----------

        data : str
            Текст задания в JSON формате


        Returns
        -------
        text : json
            Ответ сервера, содержит taskid, который необходим для получения результата

        """
        return self._send_task('adsample', data)

    def wait_task(self, tsk, status_delay=3, task_delay=0.2):
        """
        Ожидает окончание расчета задания или заданий.

        Parameters
        ----------

        tsk : dict|list
            Задание в формате

                {
                    'taskId': 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx',
                    'userName': 'user.name',
                    'message': 'Задача поступила в обработку'
                }
            или список заданий
                 [
                    {
                        'task': {
                            'taskId': 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx',
                            'userName': 'user.name',
                            'message': 'Задача поступила в обработку'
                        }
                    },
                    ...
                ]

        status_delay : int
            Задержка в секундах между опросом статуса. По умолчанию 3 с

        task_delay : int
            Задержка в секундах между опросом статуса каждого задания для списка заданий. По умолчанию 0.2 с

        Returns
        -------
        tsk : dict|list
            Возвращает задание или список заданий
        """
        errs = dict()
        if isinstance(tsk, dict):
            if tsk.get('taskId') is not None:
                tid = tsk.get('taskId', None)
                task_state = ''
                task_state_obj = None
                cnt = 0
                while cnt < 5:
                    try:
                        time.sleep(status_delay)
                        task_state_obj = self.network_module.send_request('get', f'/task/state/{tid}')
                    except errors.BadRequestError:
                        cnt += 1
                        print(cnt)
                    except Exception as e:
                        raise errors.MediascopeApiError(f'Ошибка при получении статуса задания: {e}')
                    else:
                        break

                if task_state_obj is not None:
                    task_state = task_state_obj.get('taskStatus', '')

                print(f'Расчет задачи (id: {tsk["taskId"]}) [', end='')
                s = dt.datetime.now()
                # DONE, FAILED, IN_PROGRESS, CANCELLED, IN_QUEUE
                while task_state == 'IN_QUEUE' or task_state == 'IN_PROGRESS':
                    print('=', end=' ')
                    time.sleep(status_delay)
                    task_state_obj = self.network_module.send_request('get', f'/task/state/{tsk["taskId"]}')
                    if task_state_obj is not None:
                        task_state = task_state_obj.get('taskStatus', '')
                if task_state == 'FAILED':
                    print(f"Задача завершилась с ошибкой: {task_state_obj.get('message', '')}")
                time.sleep(1)
                e = dt.datetime.now()
                print(f"] время расчета: {str(e - s)}")
                if task_state == 'DONE':
                    tsk['message'] = 'DONE'
                    tsk['dtRegister'] = task_state_obj.get('dtRegister', '')
                    tsk['dtFinish'] = task_state_obj.get('dtFinish', '')
                    tsk['taskProcessingTimeSec'] = task_state_obj.get('taskProcessingTimeSec', '')
                    return tsk
        elif isinstance(tsk, list):
            task_list = list()
            # получим все идентификаторы заданий
            for t in tsk:
                cur_task = t.get('task')
                if cur_task is None or cur_task.get('taskId') is None:
                    continue
                task_list.append(t)
            # Проверим состояние заданий
            print(f'Расчет задач ({len(task_list)}) [ ', end='')
            s = dt.datetime.now()
            while True:
                time.sleep(status_delay)
                # запросим состояние
                done_count = 0
                for t in task_list:
                    tid = t['task']['taskId']
                    task_state = ''
                    task_state_obj = self.network_module.send_request('get', f'/task/state/{tid}')
                    time.sleep(task_delay)
                    if task_state_obj is not None:
                        task_state = task_state_obj.get('taskStatus', '')

                    if task_state == 'IN_PROGRESS' \
                            or task_state == 'PENDING' \
                            or task_state == 'IN_QUEUE' \
                            or task_state == 'IDLE':
                        continue
                    elif task_state == 'DONE':
                        t['task']['message'] = 'DONE'
                        t['task']['dtRegister'] = task_state_obj.get('dtRegister', '')
                        t['task']['dtFinish'] = task_state_obj.get('dtFinish', '')
                        t['task']['taskProcessingTimeSec'] = task_state_obj.get('taskProcessingTimeSec', '')
                        done_count += 1
                    else:
                        errs[tid] = t
                        errs[tid]['state'] = task_state
                        errs[tid]['message'] = task_state_obj.get('message', '')
                        done_count += 1
                print('=', end=' ')
                if done_count == len(tsk):
                    break

            if len(errs) > 0:
                print("Одна или несколько задач завершились с ошибкой")
                for tid, task_state in errs.items():
                    print(f"Задача: {tid} состояние: {task_state}")
                return None
            e = dt.datetime.now()
            print(f"] время расчета: {str(e - s)}")
            return tsk

    def get_status(self, tsk):
        """
        Получить статус расчета задания.

        Parameters
        ----------

        tsk : dict
            Задание в формате

                {
                    'taskId': 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx',
                    'userName': 'user.name',
                    'message': 'Задача поступила в обработку'
                }
        Returns
        -------
        tsk : dict
            Возвращает задание и его состояние:

                {
                    'taskId': 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx',
                    'userName': 'user.name',
                    'taskStatus': 'DONE',
                    'additionalParameters': {},
                    'dtRegister': '2024-09-30 12:17:33',
                    'dtFinish': '2024-09-30 12:17:54',
                    'taskProcessingTimeSec': 21
                }
        """
        if tsk.get('taskId') is not None:
            tid = tsk.get('taskId', None)
            task_state_obj = self.network_module.send_request('get', f'/task/state/{tid}')
            return task_state_obj

    def get_statuses(self, tsk_ids: list):
        """
        Получить статус расчета заданий.

        Parameters
        ----------

        tsk_ids : list
            Список taskId заданий

        Returns
        -------
        tsk : dict
            Возвращает задание и его состояние:

                {
                    'taskId': 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx',
                    'userName': 'user.name',
                    'taskStatus': 'DONE',
                    'additionalParameters': {},
                    'dtRegister': '2024-09-30 12:17:33',
                    'dtFinish': '2024-09-30 12:17:54',
                    'taskProcessingTimeSec': 21
                }
        """
        post_data = {
            "taskIds": tsk_ids
        }

        task_state_obj = self.network_module.send_request('post', '/task/state', json.dumps(post_data))
        return task_state_obj.get('data')

    def restart_task(self, tsk: dict):
        """
        Перезапустить задание.

        Parameters
        ----------

        tsk : dict
            Задание в формате

                {
                    'taskId': 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx',
                    'userName': 'user.name',
                    'message': 'Задача поступила в обработку'
                }
        Returns
        -------
        tsk : dict
            Возвращает задание и его состояние:

                {
                    'taskId': 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx',
                    'userName': 'user.name',
                    'taskStatus': 'IN_QUEUE',
                    'additionalParameters': {},
                    'dtRegister': '2024-09-30 12:17:33',
                }
        """
        if tsk.get('taskId') is not None:
            tid = tsk.get('taskId', None)
            task_state_obj = self.network_module.send_request('get', f'/task/state/restart/{tid}')
            return task_state_obj

    def restart_tasks(self, tsk_ids: list):
        """
        Перезапустить задания.

        Parameters
        ----------

        tsk_ids : list
            Список taskId заданий

        Returns
        -------
        tsk : dict
            Возвращает задание и его состояние:

                {
                    'taskId': 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx',
                    'userName': 'user.name',
                    'taskStatus': 'IN_QUEUE',
                    'additionalParameters': {},
                    'dtRegister': '2024-09-30 12:17:33',
                }
        """
        post_data = {
            "taskIds": tsk_ids
        }

        task_state_obj = self.network_module.send_request('post', '/task/state/restart', json.dumps(post_data))
        return task_state_obj

    def cancel_task(self, tsk: dict):
        """
        Отменить задание.

        Parameters
        ----------

        tsk : dict
            Задание в формате

                {
                    'taskId': 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx',
                    'userName': 'user.name',
                    'message': 'Задача поступила в обработку'
                }
        Returns
        -------
        tsk : dict
            Возвращает задание и его состояние:

                {
                    'taskId': 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx',
                    'userName': 'user.name',
                    'taskStatus': 'CANCELLED',
                    'additionalParameters': {},
                    'dtRegister': '2024-09-30 12:17:33',
                    'dtFinish': '2024-09-30 12:17:54',
                    'taskProcessingTimeSec': 21
                }
        """
        if tsk.get('taskId') is not None:
            tid = tsk.get('taskId', None)
            task_state_obj = self.network_module.send_request('get', f'/task/state/cancel/{tid}')
            return task_state_obj

    def cancel_tasks(self, tsk_ids: list):
        """
        Отменить задания.

        Parameters
        ----------

        tsk_ids : list
            Список taskId заданий

        Returns
        -------
        tsk : dict
            Возвращает задание и его состояние:

                {
                    'taskId': 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx',
                    'userName': 'user.name',
                    'taskStatus': 'CANCELLED',
                    'additionalParameters': {},
                    'dtRegister': '2024-09-30 12:17:33',
                    'dtFinish': '2024-09-30 12:17:54',
                    'taskProcessingTimeSec': 21
                }
        """
        post_data = {
            "taskIds": tsk_ids
        }

        task_state_obj = self.network_module.send_request('post', '/task/state/cancel', json.dumps(post_data))
        return task_state_obj

    def get_result(self, tsk):
        """
        Получить результат выполнения задания по его ID

        Parameters
        ----------

        tsk : dict
            Задание


        Returns
        -------
        text : json
            Результат выполнения задания в JSON формате

        """
        if tsk is None or tsk.get('taskId') is None:
            return None
        return self.network_module.send_request('get', f'/task/result/{tsk["taskId"]}')

    def result2table(self, data, project_name=None, time_separator=True):
        """
        Преобразовать результат выполнения задания из JSON в DataFrame

        Parameters
        ----------

        data : dict
            Результат выполнения задания в JSON формате

        project_name : str
            Название проекта

        time_separator : bool, default True
            Настройка формата атрибутов времени (время начала, время окончания).
            True: значения выгружаются в виде строки ЧЧ:ММ:СС; False: в формате int без разделителей.

        Returns
        -------
        result : DataFrame
            DataFrame с результатом выполнения задания
        """
        res = {}
        if data is None or not isinstance(data, dict):
            return None

        if 'taskId' not in data or 'resultBody' not in data:
            return None

        if isinstance(data['resultBody'], list) and len(data['resultBody']) == 0:
            msg = data.get('message', None)
            if msg is not None:
                print(msg)

        slices = set()
        statistics = set()

        for item in data['resultBody']:
            stat = item['statistics']
            sls = item['slice']
            for k in sls.keys():
                if k not in slices:
                    slices.add(k)
                    res[k] = []

            for k in stat.keys():
                if k not in statistics:
                    statistics.add(k)
                    res[k] = []

        for item in data['resultBody']:
            stat = item['statistics']
            sls = item['slice']
            for k in slices:
                if k in sls:
                    v = str(sls[k])
                else:
                    v = '-'
                res[k].append(v)

            for k in statistics:
                if k in stat:
                    v = stat[k]
                else:
                    v = None
                res[k].append(v)

        df = pd.DataFrame(res)
        self._get_text_names(df, time_separator=time_separator)
        df.replace(to_replace=[None], value=np.nan, inplace=True)
        if project_name is not None:
            df.insert(0, 'prj_name', project_name)
        # df['date'] = pd.to_datetime(df['date'])

        else:
            return df

    def _get_text_names(self, df, with_id=False, time_separator=True):
        df = pd.DataFrame()
        if time_separator:
            df = self._get_time_separator_name_for(df)
        df = self._get_text_name_for_weekday(df)
        return df

    # добавление разделителей в строковое поле с временем
    def _get_time_separator_name_for(self, df: pd.DataFrame):
        if not isinstance(df, pd.DataFrame):
            return

        for col in df.columns:
            if col in ['programStartTime', 'programStartTimeOriginal', 'programFinishTime', 'programFinishTimeOriginal',
                       'breaksStartTime', 'breaksStartTimeOriginal', 'breaksFinishTime', 'breaksFinishTimeOriginal',
                       'adStartTime', 'adStartTimeOriginal', 'adFinishTime', 'adFinishTimeOriginal']:
                df[col] = df[col].str[0:-4] + ':' + df[col].str[-4:-2] + ':' + df[col].str[-2:]

        return df

        # замена ид дня недели на текст

    def _get_text_name_for_weekday(self, df: pd.DataFrame):
        if not isinstance(df, pd.DataFrame):
            return

        di = {
            "1": "Понедельник",
            "2": "Вторник",
            "3": "Среда",
            "4": "Четверг",
            "5": "Пятница",
            "6": "Суббота",
            "7": "Воскресенье"
        }

        for col in df.columns:
            if col == 'researchWeekDay':
                df[col] = df[col].map(di)

        return df

    def get_active_tasks_count(self):
        """
        Получить количество активных задач пользователя.

        Returns
        -------
        active_tasks_count : int
            Возвращает количество активных задач пользователя.

        """

        active_tasks_count_obj = self.network_module.send_request('get', '/task/state/active-tasks-count')
        return active_tasks_count_obj.get('count')
