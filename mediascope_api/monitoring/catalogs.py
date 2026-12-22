"""
module for work with Monitoring catalog
"""
import json
import pandas as pd
from ..core import net
from ..core import utils


class MonitoringCats:
    """
    Класс для работы с каталогами Monitoring
    """
    _urls = {
        'surface_subcategory': '/dictionary/surface-subcategory',
            'surface_segment': '/dictionary/surface-segment',
            'surface_motion_type': '/dictionary/surface-motion-type',
            'surface_category': '/dictionary/surface-category',
            'subholding': '/dictionary/subholding',
            'slogan': '/dictionary/slogan',
            'research_week_day': '/dictionary/researchweek-day',
            'research_date_type': '/dictionary/researchday-type',
            'qr_code_url': '/dictionary/qr-code-url',
            'program': '/dictionary/program',
            'product_subbrand': '/dictionary/product-subbrand',
            'product_subbrand_list': '/dictionary/product-subbrand-list',
            'product_model': '/dictionary/product-model',
            'product_model_list': '/dictionary/product-model-list',
            'product_category': '/dictionary/product-category',
            'product_category_level4_list': '/dictionary/product-category-list4',
            'product_category_level3_list': '/dictionary/product-category-list3',
            'product_category_level2_list': '/dictionary/product-category-list2',
            'product_category_level4': '/dictionary/product-category-level4',
            'product_category_level3': '/dictionary/product-category-level3',
            'product_category_level2': '/dictionary/product-category-level2',
            'product_category_level1': '/dictionary/product-category-level1',
            'product_brand': '/dictionary/product-brand',
            'product_brand_list': '/dictionary/product-brand-list',
            'product_advertiser': '/dictionary/product-advertiser',
            'network': '/dictionary/network',
            'media_type': '/dictionary/media-type',
            'media_carrier': '/dictionary/media-carrier',
            'issue_status': '/dictionary/issue-status',
            'holding': '/dictionary/holding',
            'geo_region_list': '/dictionary/geo-region-list',
            'geo_district_list': '/dictionary/geo-district-list',
            'distribution_type': '/dictionary/distribution-type',
            'creative_link': '/dictionary/creative-link',
            'calendar': '/dictionary/calendar',
            'break_type': '/dictionary/break-type',
            'break_position': '/dictionary/break-position',
            'break_content_type': '/dictionary/break-content-type',
            'appendix': '/dictionary/appendix',
            'age_restriction': '/dictionary/age-restriction',
            'advertiser_tree': '/dictionary/advertiser-tree',
            'advertiser_list': '/dictionary/advertiser-list',
            'ad': '/dictionary/ad',
            'ad_type': '/dictionary/ad-type',
            'ad_surface': '/dictionary/ad-surface',
            'ad_style': '/dictionary/ad-style',
            'ad_structure': '/dictionary/ad-structure',
            'ad_slogan': '/dictionary/ad-slogan',
            'slogan_type': '/dictionary/slogan-type',
            'is_prime_time': '/dictionary/is-prime-time',
            'has_qr_code': '/dictionary/has-qr-code',
            'availability_period': '/period/availability-period',
            'kit': '/kit'
    }

    def __new__(cls, facility_id=None, settings_filename: str = None, cache_path: str = None,
                cache_enabled: bool = True, username: str = None, passw: str = None, root_url: str = None,
                client_id: str = None, client_secret: str = None, keycloak_url: str = None, *args, **kwargs):
        _ = facility_id
        if not hasattr(cls, 'instance'):
            # print("Creating Instance")
            cls.instance = super(MonitoringCats, cls).__new__(
                cls, *args, **kwargs)
        return cls.instance

    def __init__(self,  facility_id=None, settings_filename: str = None, cache_path: str = None,
                 cache_enabled: bool = True, username: str = None, passw: str = None, root_url: str = None,
                 client_id: str = None, client_secret: str = None, keycloak_url: str = None, *args, **kwargs):
        _ = facility_id
        super().__init__(*args, **kwargs)
        self.msapi_network = net.MediascopeApiNetwork(settings_filename, cache_path, cache_enabled, username, passw,
                                                      root_url, client_id, client_secret, keycloak_url)
        self.units = self.get_units()

    @staticmethod
    def _get_query(vals):
        if not isinstance(vals, dict):
            return None
        query = ''
        for k, v in vals.items():
            if v is None:
                continue
            val = str(v).strip()
            if len(val) > 0:
                query += f'&{k}={v}'
        if len(query) > 0:
            query = '?' + query[1:]
        return query

    @staticmethod
    def _get_post_data(vals):
        if not isinstance(vals, dict):
            return None
        data = {}
        for k, v in vals.items():
            if v is None:
                data[k] = None
                continue

            if isinstance(v, str):
                val = []
                for i in v.split(','):
                    val.append(str(i).strip())
                v = val
            if isinstance(v, list):
                data[k] = v

        if len(data) > 0:
            return json.dumps(data)

    def get_slices(self, slice_name):
        """
        Получить список срезов
        """
        if not isinstance(self.tv_units, dict) or \
            self.tv_units.get('slices', None) is None or \
            self.tv_units['slices'].get(slice_name, None) is None:
            return
        return self.tv_units['slices'][slice_name]

    @staticmethod
    def _print_header(header, offset, limit):
        if not isinstance(header, dict) or 'total' not in header:
            return
        total = header["total"]
        print(
            f'Запрошены записи: {offset} - {offset + limit}\nВсего найдено записей: {total}\n')

    def _get_dict(self, entity_name, search_params=None, body_params=None, offset=None, limit=None, use_cache=False,
                  request_type='post', show_header=True):
        """
        Получить словарь из API

        Parameters
        ----------

        entity_name : str
            Название объекта словаря, см (_dictionary_urls)

        search_params : dict
            Словарь с параметрами поиска

        body_params : dict
            Словарь с параметрами в теле запроса

        offset : int
            Смещение от начала набора отобранных данных.
            Используется в связке с параметром 'limit': в случае использования одного параметра,
            другой также должен быть задан.

        limit : int
            Количество записей в возвращаемом наборе данных.
            Используется в связке с параметром 'offset': в случае использования одного параметра,
            другой также должен быть задан.
            Если смещение не требуется, то в 'offset' может быть передан 0.

        request_type : str
            Тип запроса (по умолчанию post)

        show_header : bool
            Вывод информации о количестве загруженных записей. По умолчанию включено (True).

        Returns
        -------
        products : DataFrame

            DataFrame с объектами словаря
        """

        if limit is not None and offset is None:
            raise ValueError("Необходимо указать значение параметра offset. Укажите 0, если смещение не требуется")

        if offset is not None and limit is None:
            raise ValueError("Необходимо указать значение параметра limit")

        if self._urls.get(entity_name) is None:
            return None

        url = self._urls[entity_name]
        query_dict = search_params
        if offset is not None and limit is not None:
            query_dict['offset'] = offset
            query_dict['limit'] = limit

        query = self._get_query(query_dict)
        if query is not None or len(query) > 0:
            url += query

        post_data = self._get_post_data(body_params)

        data = self.msapi_network.send_request_lo(
            request_type, url, data=post_data, use_cache=use_cache)

        if data is None or not isinstance(data, dict):
            return None

        if 'header' not in data or 'data' not in data:
            return data

        # извлекаем все заголовки столбцов (их может быть разное количество, особенно для поля notes)
        res_headers = []
        for item in data['data']:
            for k, _ in item.items():
                if k not in res_headers:
                    res_headers.append(k)

                    # инициализируем списки данных столбцов
        res = {}
        for h in res_headers:
            res[h] = []

        # наполняем найденные столбцы значениями
        for item in data['data']:
            for h in res_headers:
                if h in item.keys():
                    res[h].append(item[h])
                else:
                    res[h].append('')

        # print header
        if show_header:
            if offset is not None and limit is not None:
                self._print_header(data['header'], offset, limit)
            else:
                self._print_header(data['header'], 0, data['header']['total'])
        return pd.DataFrame(res)

    def get_slogan(self, ids=None, text=None, etext=None, description=None,
                   order_by='id', order_dir=None, offset=None, limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию слоганов

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов слоганов

        text : str or list of str
            Поиск по тексту слогана

        etext : str or list of str
            Поиск по англоязычному тексту слогана

        description : str or list of str
            Поиск по описанию слогана

        order_by : string, default 'id'
            Поле, по которому происходит сортировка

        order_dir : string
            Направление сортировки данных. Возможные значения ASC - по возрастанию и DESC - по убыванию.

        offset : int
            Смещение от начала набора отобранных данных.
            Используется в связке с параметром 'limit': в случае использования одного параметра,
            другой также должен быть задан.

        limit : int
            Количество записей в возвращаемом наборе данных.
            Используется в связке с параметром 'offset': в случае использования одного параметра,
            другой также должен быть задан.
            Если смещение не требуется, то в 'offset' может быть передан 0.

        use_cache : bool
            Использовать кэширование: True - да, False - нет
            Если опция включена (True), метод при первом получении справочника
            сохраняет его в кэш на локальном диске, а при следующих запросах этого же справочника
            с такими же параметрами - читает его из кэша, это позволяет существенно ускорить
            получение данных.

        show_header : bool
            Вывод информации о количестве загруженных записей. По умолчанию включено (True).

        Returns
        -------
        media : DataFrame

            DataFrame с суббрендами
        """

        search_params = {
            'orderBy': order_by,
            'orderDir': order_dir
        }

        body_params = {
            "id": ids,
            "text": text,
            "etext": etext,
            "description": description,
        }

        df_sub = self._get_dict(entity_name='slogan', search_params=search_params, body_params=body_params,
                                offset=offset, limit=limit, use_cache=use_cache, show_header=show_header)

        return df_sub.reindex(columns=['id', 'text', 'etext', 'description'],fill_value='')
    
    
    def get_surface_category(self, ids=None, name=None, ename=None,
                             order_by='id', order_dir=None, offset=None,
                             limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию категорий рекламных поверхностей

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов категорий рекламных поверхностей
        name : str or list of str
            Поиск по имени категории рекламной поверхности
        ename : str or list of str
            Поиск по англоязычному имени категории рекламной поверхности
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных. Возможные значения ASC - по возрастанию и DESC - по убыванию.
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование: True - да, False - нет
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с категориями рекламных поверхностей (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='surface_category', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_surface_subcategory(self, ids=None, name=None, ename=None,
                                 order_by='id', order_dir=None, offset=None,
                                 limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию подкатегорий рекламных поверхностей

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов подкатегорий рекламных поверхностей
        name : str or list of str
            Поиск по имени подкатегории рекламной поверхности
        ename : str or list of str
            Поиск по англоязычному имени подкатегории рекламной поверхности
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных. Возможные значения ASC - по возрастанию и DESC - по убыванию.
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование: True - да, False - нет
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с подкатегориями рекламных поверхностей (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='surface_subcategory', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_surface_segment(self, ids=None, name=None, ename=None,
                            order_by='id', order_dir=None, offset=None,
                            limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию сегментов рекламных поверхностей

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов сегментов рекламных поверхностей
        name : str or list of str
            Поиск по имени сегмента рекламной поверхности
        ename : str or list of str
            Поиск по англоязычному имени сегмента рекламной поверхности
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных. Возможные значения ASC - по возрастанию и DESC - по убыванию.
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование: True - да, False - нет
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с сегментами рекламных поверхностей (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='surface_segment', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_surface_motion_type(self, ids=None, name=None, ename=None,
                                 order_by='id', order_dir=None, offset=None,
                                 limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию типов движения рекламных поверхностей

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов типов движения рекламных поверхностей
        name : str or list of str
            Поиск по имени типа движения рекламной поверхности
        ename : str or list of str
            Поиск по англоязычному имени типа движения рекламной поверхности
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных. Возможные значения ASC - по возрастанию и DESC - по убыванию.
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование: True - да, False - нет
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с типами движения рекламных поверхностей (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='surface_motion_type', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_ad_surface(self, ids=None, ad_structure_id=None, height=None, width=None,
                       surface_index=None, surface_segment_id=None,
                       surface_category_id=None, surface_subcategory_id=None,
                       surface_motion_type_id=None, surface_count=None,
                       order_by='id', order_dir=None, offset=None,
                       limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию рекламных поверхностей

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов рекламных поверхностей
        ad_structure_id : str or list of str
            Поиск по идентификатору структуры рекламы
        height : str or list of str
            Поиск по высоте
        width : str or list of str
            Поиск по ширине
        surface_index : str or list of str
            Поиск по индексу поверхности
        surface_segment_id : str or list of str
            Поиск по идентификатору сегмента рекламной поверхности
        surface_category_id : str or list of str
            Поиск по идентификатору категории рекламной поверхности
        surface_subcategory_id : str or list of str
            Поиск по идентификатору подкатегории рекламной поверхности
        surface_motion_type_id : str or list of str
            Поиск по идентификатору типа движения рекламной поверхности
        surface_count : str or list of str
            Поиск по количеству рекламных поверхностей
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с рекламными поверхностями
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "adStructureId": ad_structure_id,
            "height": height,
            "width": width,
            "surfaceIndex": surface_index,
            "surfaceSegmentId": surface_segment_id,
            "surfaceCategoryId": surface_category_id,
            "surfaceSubcategoryId": surface_subcategory_id,
            "surfaceMotionTypeId": surface_motion_type_id,
            "surfaceCount": surface_count
        }
        
        df = self._get_dict(entity_name='ad_surface', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=[
            'id', 'adStructureId', 'height', 'width',
            'surfaceIndex', 'surfaceSegmentId', 'surfaceCategoryId',
            'surfaceSubcategoryId', 'surfaceMotionTypeId', 'surfaceCount'
        ], fill_value='')

    # ==================== 2. Реклама и креативы (Ad & Creative) ====================
    
    def get_ad(self, ad_id=None, original_ad_id=None, ad_name=None, ad_ename=None,
               media_type_id=None, description=None, description_ai=None,
               short_description_ai=None, ad_style_id=None, ad_type_id=None,
               age_restriction_id=None, advertiser_list_id=None,
               product_brand_list_id=None, product_subbrand_list_id=None,
               product_model_list_id=None, product_category_level2_list_id=None,
               product_category_level3_list_id=None, product_category_level4_list_id=None,
               priority0_product_model_list_id=None, priority1_product_model_list_id=None,
               priority2_product_model_list_id=None, qr_code_url=None,
               is_qr_code_exists=None, qr_code_duration=None,
               first_issue_date=None, duration=None, original_photo_sample_id=None,
               is_model_list_complete=None, is_non_standart_placement=None,
               print_standart_design_id=None, web_standart_format=None,
               order_by='adId', order_dir=None, offset=None,
               limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию роликов рекламы

        Parameters
        ----------
        ad_id : str or list of str
            Поиск по идентификатору рекламы
        original_ad_id : str or list of str
            Поиск по оригинальному идентификатору рекламы
        ad_name : str or list of str
            Поиск по названию рекламы
        ad_ename : str or list of str
            Поиск по названию рекламы на английском
        media_type_id : str or list of str
            Поиск по идентификатору типа медиа
        description : str or list of str
            Поиск по описанию
        description_ai : str or list of str
            Поиск по описанию AI
        short_description_ai : str or list of str
            Поиск по краткому описанию AI
        ad_style_id : str or list of str
            Поиск по идентификатору стиля рекламы
        ad_type_id : str or list of str
            Поиск по идентификатору типа рекламы
        age_restriction_id : str or list of str
            Поиск по идентификатору возрастного ограничения
        advertiser_list_id : str or list of str
            Поиск по идентификатору списка рекламодателей
        product_brand_list_id : str or list of str
            Поиск по идентификатору списка брендов продукта
        product_subbrand_list_id : str or list of str
            Поиск по идентификатору списка суббрендов продукта
        product_model_list_id : str or list of str
            Поиск по идентификатору списка моделей продукта
        product_category_level2_list_id : str or list of str
            Поиск по идентификатору списка категорий продукта L2
        product_category_level3_list_id : str or list of str
            Поиск по идентификатору списка категорий продукта L3
        product_category_level4_list_id : str or list of str
            Поиск по идентификатору списка категорий продукта L4
        priority0_product_model_list_id : str or list of str
            Поиск по идентификатору списка моделей продукта приоритет 0
        priority1_product_model_list_id : str or list of str
            Поиск по идентификатору списка моделей продукта приоритет 1
        priority2_product_model_list_id : str or list of str
            Поиск по идентификатору списка моделей продукта приоритет 2
        qr_code_url : str or list of str
            Поиск по URL QR-кода
        is_qr_code_exists : str or list of str
            Поиск по наличию QR-кода
        qr_code_duration : str or list of str
            Поиск по длительности QR-кода
        first_issue_date : str or list of str
            Поиск по дате первого выпуска
        duration : str or list of str
            Поиск по длительности
        original_photo_sample_id : str or list of str
            Поиск по оригинальному идентификатору образца фото
        is_model_list_complete : str or list of str
            Поиск по полноте списка моделей
        is_non_standart_placement : str or list of str
            Поиск по нестандартному размещению
        print_standart_design_id : str or list of str
            Поиск по идентификатору стандартного дизайна для печати
        web_standart_format : str or list of str
            Поиск по стандартному формату для веб
        order_by : string, default 'adId'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с роликами рекламы
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "adId": ad_id,
            "originalAdId": original_ad_id,
            "adName": ad_name,
            "adEName": ad_ename,
            "mediaTypeId": media_type_id,
            "description": description,
            "descriptionAI": description_ai,
            "shortDescriptionAI": short_description_ai,
            "adStyleId": ad_style_id,
            "adTypeId": ad_type_id,
            "ageRestrictionId": age_restriction_id,
            "advertiserListId": advertiser_list_id,
            "productBrandListId": product_brand_list_id,
            "productSubbrandListId": product_subbrand_list_id,
            "productModelListId": product_model_list_id,
            "productCategoryLevel2ListId": product_category_level2_list_id,
            "productCategoryLevel3ListId": product_category_level3_list_id,
            "productCategoryLevel4ListId": product_category_level4_list_id,
            "priority0ProductModelListId": priority0_product_model_list_id,
            "priority1ProductModelListId": priority1_product_model_list_id,
            "priority2ProductModelListId": priority2_product_model_list_id,
            "qrCodeUrl": qr_code_url,
            "isQRCodeExists": is_qr_code_exists,
            "qrCodeDuration": qr_code_duration,
            "firstIssueDate": first_issue_date,
            "duration": duration,
            "originalPhotoSampleId": original_photo_sample_id,
            "isModelListComplete": is_model_list_complete,
            "isNonStandartPlacement": is_non_standart_placement,
            "printStandartDesignId": print_standart_design_id,
            "webStandartFormat": web_standart_format
        }
        
        df = self._get_dict(entity_name='ad', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=[
            'id', 'originalAdId', 'adName', 'adEName', 'mediaTypeId',
            'description', 'descriptionAI', 'shortDescriptionAI',
            'adStyleId', 'adTypeId', 'ageRestrictionId',
            'advertiserListId', 'productBrandListId', 'productSubbrandListId',
            'productModelListId', 'productCategoryLevel2ListId',
            'productCategoryLevel3ListId', 'productCategoryLevel4ListId',
            'priority0ProductModelListId', 'priority1ProductModelListId',
            'priority2ProductModelListId', 'qrCodeUrl', 'isQRCodeExists',
            'qrCodeDuration', 'firstIssueDate', 'duration',
            'originalPhotoSampleId', 'isModelListComplete',
            'isNonStandartPlacement', 'printStandartDesignId', 'webStandartFormat'
        ], fill_value='')
    
    def get_ad_type(self, ids=None, name=None, ename=None, description=None,
                    order_by='id', order_dir=None, offset=None,
                    limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию типов рекламы

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов типов рекламы
        name : str or list of str
            Поиск по имени типа рекламы
        ename : str or list of str
            Поиск по англоязычному имени типа рекламы
        description : str or list of str
            Поиск по описанию типа рекламы
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с типами рекламы (id, name, ename, description)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "name": name,
            "ename": ename,
            "description": description
        }
        
        df = self._get_dict(entity_name='ad_type', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename', 'description'], fill_value='')
    
    def get_ad_style(self, ids=None, name=None, ename=None, description=None,
                     order_by='id', order_dir=None, offset=None,
                     limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию стилей рекламы

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов стилей рекламы
        name : str or list of str
            Поиск по имени стиля рекламы
        ename : str or list of str
            Поиск по англоязычному имени стиля рекламы
        description : str or list of str
            Поиск по описанию стиля рекламы
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame со стилями рекламы (id, name, ename, description)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "name": name,
            "ename": ename,
            "description": description
        }
        
        df = self._get_dict(entity_name='ad_style', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename', 'description'], fill_value='')
    
    def get_ad_structure(self, ids=None, address_name=None, address_description=None,
                         region_id=None, district_id=None,
                         h3_hex_index=None, h3_hex_level=None,
                         order_by='id', order_dir=None, offset=None,
                         limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию структур рекламы

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов структур рекламы
        address_name : str or list of str
            Поиск по названию адреса
        address_description : str or list of str
            Поиск по описанию адреса
        region_id : str or list of str
            Поиск по идентификатору региона
        district_id : str or list of str
            Поиск по идентификатору района
        h3_hex_index : str or list of str
            Поиск по индексу гексагона
        h3_hex_level : str or list of str
            Поиск по уровню разрешения гексагона
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame со структурами рекламы
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "addressName": address_name,
            "addressDescription": address_description,
            "regionId": region_id,
            "districtId": district_id,
            "h3HexIndex": h3_hex_index,
            "h3HexLevel": h3_hex_level
        }
        
        df = self._get_dict(entity_name='ad_structure', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=[
            'id', 'addressName', 'addressDescription',
            'regionId', 'districtId', 'h3HexIndex', 'h3HexLevel'
        ], fill_value='')
    
    def get_ad_slogan(self, ids=None, slogan_id=None, slogan_type=None,
                      order_by='id', order_dir=None, offset=None,
                      limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию слоганов рекламы

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов слоганов рекламы
        slogan_id : str or list of str
            Поиск по идентификатору слогана
        slogan_type : str or list of str
            Поиск по типу слогана
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame со слоганами рекламы (id, sloganId, sloganType)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "sloganId": slogan_id,
            "sloganType": slogan_type
        }
        
        df = self._get_dict(entity_name='ad_slogan', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'sloganId', 'sloganType'], fill_value='')
    
    def get_creative_link(self, ids=None, original_creative_id=None, ad_id=None, media_type_id=None,
                          order_by='id', order_dir=None, offset=None,
                          limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию соответствия креативов и реклам

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов связей
        original_creative_id : str or list of str
            Поиск по идентификатору креатива в каталоге поставщика
        ad_id : str or list of str
            Поиск по идентификатору рекламы
        media_type_id : str or list of str
            Поиск по идентификатору типа медиа
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame со связями креативов и реклам (id, originalCreativeId, adId, mediaTypeId)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "originalCreativeId": original_creative_id,
            "adId": ad_id,
            "mediaTypeId": media_type_id
        }
        
        df = self._get_dict(entity_name='creative_link', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'originalCreativeId', 'adId', 'mediaTypeId'], fill_value='')

    # ==================== 3. Продукты и категории (Products & Categories) ====================
    
    def get_product_category(self, ids=None, parent_id=None, name=None, ename=None,
                             description=None, level=None,
                             order_by='id', order_dir=None, offset=None,
                             limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию категорий продуктов

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов категорий продуктов
        parent_id : str or list of str
            Поиск по идентификатору родительской категории
        name : str or list of str
            Поиск по имени категории продукта
        ename : str or list of str
            Поиск по англоязычному имени категории продукта
        description : str or list of str
            Поиск по описанию категории продукта
        level : str or list of str
            Поиск по уровню категории продукта
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с категориями продуктов (id, parentId, name, ename, description, level)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "parentId": parent_id,
            "name": name,
            "ename": ename,
            "description": description,
            "level": level
        }
        
        df = self._get_dict(entity_name='product_category', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'parentId', 'name', 'ename', 'description', 'level'], fill_value='')
    
    def get_product_category_level1(self, ids=None, parent_id=None, name=None, ename=None, description=None,
                                    order_by='id', order_dir=None, offset=None,
                                    limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию категорий продуктов 1 уровня

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов категорий продуктов 1 уровня
        parent_id : str or list of str
            Поиск по идентификатору родительской категории
        name : str or list of str
            Поиск по имени категории продукта
        ename : str or list of str
            Поиск по англоязычному имени категории продукта
        description : str or list of str
            Поиск по описанию категории продукта
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с категориями продуктов 1 уровня (id, parentId, name, ename, description)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "parentId": parent_id,
            "name": name,
            "ename": ename,
            "description": description
        }
        
        df = self._get_dict(entity_name='product_category_level1', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'parentId', 'name', 'ename', 'description'], fill_value='')
    
    def get_product_category_level2(self, ids=None, parent_id=None, name=None, ename=None, description=None,
                                    order_by='id', order_dir=None, offset=None,
                                    limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию категорий продуктов 2 уровня

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов категорий продуктов 2 уровня
        parent_id : str or list of str
            Поиск по идентификатору родительской категории
        name : str or list of str
            Поиск по имени категории продукта
        ename : str or list of str
            Поиск по англоязычному имени категории продукта
        description : str or list of str
            Поиск по описанию категории продукта
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с категориями продуктов 2 уровня (id, parentId, name, ename, description)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "parentId": parent_id,
            "name": name,
            "ename": ename,
            "description": description
        }
        
        df = self._get_dict(entity_name='product_category_level2', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'parentId', 'name', 'ename', 'description'], fill_value='')
    
    def get_product_category_level3(self, ids=None, parent_id=None, name=None, ename=None, description=None,
                                    order_by='id', order_dir=None, offset=None,
                                    limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию категорий продуктов 3 уровня

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов категорий продуктов 3 уровня
        parent_id : str or list of str
            Поиск по идентификатору родительской категории
        name : str or list of str
            Поиск по имени категории продукта
        ename : str or list of str
            Поиск по англоязычному имени категории продукта
        description : str or list of str
            Поиск по описанию категории продукта
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с категориями продуктов 3 уровня (id, parentId, name, ename, description)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "parentId": parent_id,
            "name": name,
            "ename": ename,
            "description": description
        }
        
        df = self._get_dict(entity_name='product_category_level3', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'parentId', 'name', 'ename', 'description'], fill_value='')
    
    def get_product_category_level4(self, ids=None, parent_id=None, name=None, ename=None, description=None,
                                    order_by='id', order_dir=None, offset=None,
                                    limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию категорий продуктов 4 уровня

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов категорий продуктов 4 уровня
        parent_id : str or list of str
            Поиск по идентификатору родительской категории
        name : str or list of str
            Поиск по имени категории продукта
        ename : str or list of str
            Поиск по англоязычному имени категории продукта
        description : str or list of str
            Поиск по описанию категории продукта
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с категориями продуктов 4 уровня (id, parentId, name, ename, description)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "parentId": parent_id,
            "name": name,
            "ename": ename,
            "description": description
        }
        
        df = self._get_dict(entity_name='product_category_level4', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'parentId', 'name', 'ename', 'description'], fill_value='')
    
    def get_product_category_level2_list(self, ids=None, name=None, ename=None,
                                         order_by='id', order_dir=None, offset=None,
                                         limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию списков категорий продуктов уровня 2

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов списков категорий L2
        name : str or list of str
            Поиск по имени списка категорий L2
        ename : str or list of str
            Поиск по англоязычному имени списка категорий L2
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame со списками категорий L2 (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='product_category_level2_list', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_product_category_level3_list(self, ids=None, name=None, ename=None,
                                         order_by='id', order_dir=None, offset=None,
                                         limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию списков категорий продуктов уровня 3

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов списков категорий L3
        name : str or list of str
            Поиск по имени списка категорий L3
        ename : str or list of str
            Поиск по англоязычному имени списка категорий L3
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame со списками категорий L3 (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='product_category_level3_list', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_product_category_level4_list(self, ids=None, name=None, ename=None,
                                         order_by='id', order_dir=None, offset=None,
                                         limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию списков категорий продуктов уровня 4

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов списков категорий L4
        name : str or list of str
            Поиск по имени списка категорий L4
        ename : str or list of str
            Поиск по англоязычному имени списка категорий L4
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame со списками категорий L4 (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='product_category_level4_list', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_product_brand(self, ids=None, name=None, ename=None, description=None,
                          order_by='id', order_dir=None, offset=None,
                          limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию брендов продуктов

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов брендов продуктов
        name : str or list of str
            Поиск по имени бренда продукта
        ename : str or list of str
            Поиск по англоязычному имени бренда продукта
        description : str or list of str
            Поиск по описанию бренда продукта
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с брендами продуктов (id, name, ename, description)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "name": name,
            "ename": ename,
            "description": description
        }
        
        df = self._get_dict(entity_name='product_brand', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename', 'description'], fill_value='')
    
    def get_product_brand_list(self, ids=None, name=None, ename=None,
                               order_by='id', order_dir=None, offset=None,
                               limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию списков брендов продуктов

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов списков брендов
        name : str or list of str
            Поиск по имени списка брендов
        ename : str or list of str
            Поиск по англоязычному имени списка брендов
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame со списками брендов (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='product_brand_list', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_product_subbrand(self, ids=None, brand_id=None, name=None, ename=None, description=None,
                             order_by='id', order_dir=None, offset=None,
                             limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию суббрендов продуктов

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов суббрендов продуктов
        brand_id : str or list of str
            Поиск по идентификатору бренда продукта
        name : str or list of str
            Поиск по имени суббренда продукта
        ename : str or list of str
            Поиск по англоязычному имени суббренда продукта
        description : str or list of str
            Поиск по описанию суббренда продукта
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с суббрендами продуктов (id, brandId, name, ename, description)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "brandId": brand_id,
            "name": name,
            "ename": ename,
            "description": description
        }
        
        df = self._get_dict(entity_name='product_subbrand', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'brandId', 'name', 'ename', 'description'], fill_value='')
    
    def get_product_subbrand_list(self, ids=None, name=None, ename=None,
                                  order_by='id', order_dir=None, offset=None,
                                  limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию списков суббрендов продуктов

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов списков суббрендов
        name : str or list of str
            Поиск по имени списка суббрендов
        ename : str or list of str
            Поиск по англоязычному имени списка суббрендов
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame со списками суббрендов (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='product_subbrand_list', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_product_model(self, ids=None, category_id=None, subbrand_id=None,
                          name=None, ename=None, description=None,
                          order_by='id', order_dir=None, offset=None,
                          limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию моделей продуктов

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов моделей продуктов
        category_id : str or list of str
            Поиск по идентификатору категории продукта
        subbrand_id : str or list of str
            Поиск по идентификатору суббренда продукта
        name : str or list of str
            Поиск по имени модели продукта
        ename : str or list of str
            Поиск по англоязычному имени модели продукта
        description : str or list of str
            Поиск по описанию модели продукта
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с моделями продуктов (id, categoryId, subbrandId, name, ename, description)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "categoryId": category_id,
            "subbrandId": subbrand_id,
            "name": name,
            "ename": ename,
            "description": description
        }
        
        df = self._get_dict(entity_name='product_model', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'categoryId', 'subbrandId', 'name', 'ename', 'description'], fill_value='')
    
    def get_product_model_list(self, ids=None, name=None, ename=None,
                               order_by='id', order_dir=None, offset=None,
                               limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию списков моделей продуктов

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов списков моделей
        name : str or list of str
            Поиск по имени списка моделей
        ename : str or list of str
            Поиск по англоязычному имени списка моделей
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame со списками моделей (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='product_model_list', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_product_advertiser(self, ids=None, name=None, ename=None, description=None,
                               order_by='id', order_dir=None, offset=None,
                               limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию рекламодателей продуктов

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов рекламодателей продуктов
        name : str or list of str
            Поиск по имени рекламодателя продукта
        ename : str or list of str
            Поиск по англоязычному имени рекламодателя продукта
        description : str or list of str
            Поиск по описанию рекламодателя продукта
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с рекламодателями продуктов (id, name, ename, description)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "name": name,
            "ename": ename,
            "description": description
        }
        
        df = self._get_dict(entity_name='product_advertiser', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename', 'description'], fill_value='')

    # ==================== 4. Рекламодатели и холдинги (Advertisers & Holdings) ====================
    
    def get_advertiser_tree(self, advertiser_id=None, brand_id=None, subbrand_id=None,
                            model_id=None, advertiser_name=None, advertiser_ename=None,
                            brand_name=None, brand_ename=None,
                            subbrand_name=None, subbrand_ename=None,
                            model_name=None, model_ename=None,
                            order_by='advertiserId', order_dir=None, offset=None,
                            limit=None, use_cache=False, show_header=True):
        """
        Получить дерево рекламы

        Parameters
        ----------
        advertiser_id : str or list of str
            Поиск по идентификатору рекламодателя
        brand_id : str or list of str
            Поиск по идентификатору бренда продукта
        subbrand_id : str or list of str
            Поиск по идентификатору суббренда продукта
        model_id : str or list of str
            Поиск по идентификатору модели продукта
        advertiser_name : str or list of str
            Поиск по наименованию рекламодателя
        advertiser_ename : str or list of str
            Поиск по наименованию рекламодателя на английском
        brand_name : str or list of str
            Поиск по наименованию бренда продукта
        brand_ename : str or list of str
            Поиск по наименованию бренда продукта на английском
        subbrand_name : str or list of str
            Поиск по наименованию суббренда продукта
        subbrand_ename : str or list of str
            Поиск по наименованию суббренда продукта на английском
        model_name : str or list of str
            Поиск по наименованию модели продукта
        model_ename : str or list of str
            Поиск по наименованию модели продукта на английском
        order_by : string, default 'advertiserId'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с деревом рекламы
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "advertiserId": advertiser_id,
            "brandId": brand_id,
            "subbrandId": subbrand_id,
            "modelId": model_id,
            "advertiserName": advertiser_name,
            "advertiserEname": advertiser_ename,
            "brandName": brand_name,
            "brandEname": brand_ename,
            "subbrandName": subbrand_name,
            "subbrandEname": subbrand_ename,
            "modelName": model_name,
            "modelEname": model_ename
        }
        
        df = self._get_dict(entity_name='advertiser_tree', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=[
            'advertiserId', 'brandId', 'subbrandId', 'modelId',
            'advertiserName', 'advertiserEname',
            'brandName', 'brandEname',
            'subbrandName', 'subbrandEname',
            'modelName', 'modelEname'
        ], fill_value='')
    
    def get_advertiser_list(self, ids=None, name=None, ename=None,
                            order_by='id', order_dir=None, offset=None,
                            limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию списков рекламодателей

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов списков рекламодателей
        name : str or list of str
            Поиск по имени списка рекламодателей
        ename : str or list of str
            Поиск по англоязычному имени списка рекламодателей
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame со списками рекламодателей (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='advertiser_list', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_holding(self, ids=None, name=None, ename=None, description=None,
                    order_by='id', order_dir=None, offset=None,
                    limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию холдингов

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов холдингов
        name : str or list of str
            Поиск по имени холдинга
        ename : str or list of str
            Поиск по англоязычному имени холдинга
        description : str or list of str
            Поиск по описанию холдинга
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с холдингами (id, name, ename, description)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "name": name,
            "ename": ename,
            "description": description
        }
        
        df = self._get_dict(entity_name='holding', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename', 'description'], fill_value='')
    
    def get_subholding(self, ids=None, name=None, ename=None, description=None,
                       order_by='id', order_dir=None, offset=None,
                       limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию субхолдингов

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов субхолдингов
        name : str or list of str
            Поиск по имени субхолдинга
        ename : str or list of str
            Поиск по англоязычному имени субхолдинга
        description : str or list of str
            Поиск по описанию субхолдинга
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с субхолдингами (id, name, ename, description)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "name": name,
            "ename": ename,
            "description": description
        }
        
        df = self._get_dict(entity_name='subholding', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename', 'description'], fill_value='')
    
    def get_network(self, ids=None, name=None, ename=None, description=None,
                    order_by='id', order_dir=None, offset=None,
                    limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию сетей

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов сетей
        name : str or list of str
            Поиск по имени сети
        ename : str or list of str
            Поиск по англоязычному имени сети
        description : str or list of str
            Поиск по описанию сети
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с сетями (id, name, ename, description)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "name": name,
            "ename": ename,
            "description": description
        }
        
        df = self._get_dict(entity_name='network', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename', 'description'], fill_value='')

    # ==================== 5. Медиа и носители (Media & Carriers) ====================
    
    def get_media_type(self, ids=None, name=None, ename=None, description=None,
                       order_by='id', order_dir=None, offset=None,
                       limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию типов медиа

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов типов медиа
        name : str or list of str
            Поиск по имени типа медиа
        ename : str or list of str
            Поиск по англоязычному имени типа медиа
        description : str or list of str
            Поиск по описанию типа медиа
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с типами медиа (id, name, ename, description)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "name": name,
            "ename": ename,
            "description": description
        }
        
        df = self._get_dict(entity_name='media_type', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename', 'description'], fill_value='')
    
    def get_media_carrier(self, ids=None, network_id=None, subholding_id=None, holding_id=None,
                          media_carrier_name=None, media_carrier_ename=None,
                          media_carrier_description=None, media_type_id=None,
                          media_carrier_date_from=None, media_carrier_date_to=None,
                          order_by='id', order_dir=None, offset=None,
                          limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию носителей медиа

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов медиа-носителей
        network_id : str or list of str
            Поиск по идентификатору сети
        subholding_id : str or list of str
            Поиск по идентификатору субхолдинга
        holding_id : str or list of str
            Поиск по идентификатору холдинга
        media_carrier_name : str or list of str
            Поиск по названию медиа-носителя
        media_carrier_ename : str or list of str
            Поиск по названию медиа-носителя на английском
        media_carrier_description : str or list of str
            Поиск по описанию медиа-носителя
        media_type_id : str or list of str
            Поиск по идентификатору типа медиа
        media_carrier_date_from : str or list of str
            Поиск по дате начала действия медиа-носителя
        media_carrier_date_to : str or list of str
            Поиск по дате окончания действия медиа-носителя
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с носителями медиа
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "networkId": network_id,
            "subholdingId": subholding_id,
            "holdingId": holding_id,
            "mediaCarrierName": media_carrier_name,
            "mediaCarrierEName": media_carrier_ename,
            "mediaCarrierDescription": media_carrier_description,
            "mediaTypeId": media_type_id,
            "mediaCarrierDateFrom": media_carrier_date_from,
            "mediaCarrierDateTo": media_carrier_date_to
        }
        
        df = self._get_dict(entity_name='media_carrier', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=[
            'id', 'networkId', 'subholdingId', 'holdingId',
            'mediaCarrierName', 'mediaCarrierEName', 'mediaCarrierDescription',
            'mediaTypeId', 'mediaCarrierDateFrom', 'mediaCarrierDateTo'
        ], fill_value='')

    # ==================== 6. Рекламные паузы (Breaks) ====================
    
    def get_break_type(self, ids=None, name=None, ename=None,
                       order_by='id', order_dir=None, offset=None,
                       limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию типов рекламных пауз

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов типов рекламных пауз
        name : str or list of str
            Поиск по имени типа рекламной паузы
        ename : str or list of str
            Поиск по англоязычному имени типа рекламной паузы
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с типами рекламных пауз (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='break_type', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_break_position(self, ids=None, name=None, ename=None,
                           order_by='id', order_dir=None, offset=None,
                           limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию позиций рекламных пауз

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов позиций в рекламном блоке
        name : str or list of str
            Поиск по имени позиции в рекламном блоке
        ename : str or list of str
            Поиск по англоязычному имени позиции в рекламном блоке
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с позициями рекламных пауз (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='break_position', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_break_content_type(self, ids=None, name=None, ename=None,
                               order_by='id', order_dir=None, offset=None,
                               limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию типов контента рекламных пауз

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов типов контента в рекламной паузе
        name : str or list of str
            Поиск по имени типа контента в рекламной паузе
        ename : str or list of str
            Поиск по англоязычному имени типа контента в рекламной паузе
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с типами контента рекламных пауз (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='break_content_type', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')

    # ==================== 7. Исследования и календарь (Research & Calendar) ====================
    
    def get_calendar(self, ids=None, research_day_type_id=None, research_date=None,
                     order_by='id', order_dir=None, offset=None,
                     limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию соответствия дат и дней недели

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов календарных записей
        research_day_type_id : str or list of str
            Поиск по идентификатору типа дня исследования
        research_date : str or list of str
            Поиск по дате исследования
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с календарём исследований (id, researchDayTypeId, researchDate)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "researchDayTypeId": research_day_type_id,
            "researchDate": research_date
        }
        
        df = self._get_dict(entity_name='calendar', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'researchDayTypeId', 'researchDate'], fill_value='')
    
    def get_research_week_day(self, ids=None, name=None, ename=None,
                              order_by='id', order_dir=None, offset=None,
                              limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию дней недели исследований

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов дней недели исследований
        name : str or list of str
            Поиск по имени дня недели исследования
        ename : str or list of str
            Поиск по англоязычному имени дня недели исследования
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с днями недели исследований (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='research_week_day', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_research_date_type(self, ids=None, name=None, ename=None,
                               order_by='id', order_dir=None, offset=None,
                               limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию типов дат исследований

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов типов дат исследований
        name : str or list of str
            Поиск по имени типа даты исследования
        ename : str or list of str
            Поиск по англоязычному имени типа даты исследования
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с типами дат исследований (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='research_date_type', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')

    # ==================== 8. Справочники и атрибуты (Dictionaries & Attributes) ====================
    
    def get_slogan(self, ids=None, text=None, etext=None, description=None,
                   order_by='id', order_dir=None, offset=None, limit=None, 
                   use_cache=False, show_header=True):
        """
        Получить коллекцию слоганов

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов слоганов
        text : str or list of str
            Поиск по тексту слогана
        etext : str or list of str
            Поиск по англоязычному тексту слогана
        description : str or list of str
            Поиск по описанию слогана
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных. Возможные значения ASC - по возрастанию и DESC - по убыванию.
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование: True - да, False - нет
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame со слоганами (id, text, etext, description)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "text": text,
            "etext": etext,
            "description": description
        }
        
        df = self._get_dict(entity_name='slogan', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'text', 'etext', 'description'], fill_value='')
    
    def get_slogan_type(self, ids=None, name=None, ename=None, 
                   order_by='id', order_dir=None, offset=None, limit=None, 
                   use_cache=False, show_header=True):
        """
        Получить список типов слоганов

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов слоганов
        name : str or list of str
            Поиск по тексту слогана
        ename : str or list of str
            Поиск по англоязычному тексту слогана
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных. Возможные значения ASC - по возрастанию и DESC - по убыванию.
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование: True - да, False - нет
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с типами слоганов (id, name)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "name": name,
            "ename": ename
        }
        
        df = self._get_dict(entity_name='slogan_type', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_age_restriction(self, ids=None, name=None, ename=None,
                            order_by='id', order_dir=None, offset=None,
                            limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию возрастных ограничений

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов возрастных ограничений
        name : str or list of str
            Поиск по имени возрастного ограничения
        ename : str or list of str
            Поиск по англоязычному имени возрастного ограничения
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с возрастными ограничениями (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='age_restriction', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_distribution_type(self, ids=None, name=None, ename=None,
                              order_by='id', order_dir=None, offset=None,
                              limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию типов распространения

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов типов распространения
        name : str or list of str
            Поиск по имени типа распространения
        ename : str or list of str
            Поиск по англоязычному имени типа распространения
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с типами распространения (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='distribution_type', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_issue_status(self, ids=None, name=None, ename=None,
                         order_by='id', order_dir=None, offset=None,
                         limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию статусов выпусков

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов статусов выпусков
        name : str or list of str
            Поиск по имени статуса выпуска
        ename : str or list of str
            Поиск по англоязычному имени статуса выпуска
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame со статусами выпусков (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='issue_status', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_appendix(self, ids=None, advertiser_id=None, product_brand_id=None,
                     product_model_id=None, product_subbrand_id=None,
                     product_category_level1_id=None, product_category_level2_id=None,
                     product_category_level3_id=None, product_category_level4_id=None,
                     priority=None,
                     order_by='id', order_dir=None, offset=None,
                     limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию приложений

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов приложений
        advertiser_id : str or list of str
            Поиск по идентификатору рекламодателя
        product_brand_id : str or list of str
            Поиск по идентификатору бренда продукта
        product_model_id : str or list of str
            Поиск по идентификатору модели продукта
        product_subbrand_id : str or list of str
            Поиск по идентификатору суббренда продукта
        product_category_level1_id : str or list of str
            Поиск по идентификатору категории продукта 1 уровня
        product_category_level2_id : str or list of str
            Поиск по идентификатору категории продукта 2 уровня
        product_category_level3_id : str or list of str
            Поиск по идентификатору категории продукта 3 уровня
        product_category_level4_id : str or list of str
            Поиск по идентификатору категории продукта 4 уровня
        priority : str or list of str
            Поиск по приоритету
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с приложениями
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "advertiserId": advertiser_id,
            "productBrandId": product_brand_id,
            "productModelId": product_model_id,
            "productSubbrandId": product_subbrand_id,
            "productCategoryLevel1Id": product_category_level1_id,
            "productCategoryLevel2Id": product_category_level2_id,
            "productCategoryLevel3Id": product_category_level3_id,
            "productCategoryLevel4Id": product_category_level4_id,
            "priority": priority
        }
        
        df = self._get_dict(entity_name='appendix', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=[
            'id', 'advertiserId', 'productBrandId', 'productModelId',
            'productSubbrandId', 'productCategoryLevel1Id', 'productCategoryLevel2Id',
            'productCategoryLevel3Id', 'productCategoryLevel4Id', 'priority'
        ], fill_value='')
    
    def get_qr_code_url(self, ids=None, url=None,
                        order_by='id', order_dir=None, offset=None,
                        limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию уникальных QR-код ссылок

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов QR-кодов
        url : str or list of str
            Поиск по URL QR-кода
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с QR-код ссылками (id, url)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "url": url}
        
        df = self._get_dict(entity_name='qr_code_url', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'url'], fill_value='')
    
    def get_program(self, ids=None, name=None, ename=None, notes=None, type_id=None,
                    order_by='id', order_dir=None, offset=None,
                    limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию списков программ

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов программ
        name : str or list of str
            Поиск по имени программы
        ename : str or list of str
            Поиск по англоязычному имени программы
        notes : str or list of str
            Поиск по описанию программы
        type_id : str or list of str
            Поиск по идентификатору типа медиа программы
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с программами (id, name, ename, notes, typeId)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {
            "id": ids,
            "name": name,
            "ename": ename,
            "notes": notes,
            "typeId": type_id
        }
        
        df = self._get_dict(entity_name='program', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename', 'notes', 'typeId'], fill_value='')

    # ==================== 9. География (Geography) ====================
    
    def get_geo_region_list(self, ids=None, name=None, ename=None,
                            order_by='id', order_dir=None, offset=None,
                            limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию георегионов

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов георегионов
        name : str or list of str
            Поиск по имени георегиона
        ename : str or list of str
            Поиск по англоязычному имени георегиона
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с георегионами (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='geo_region_list', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_geo_district_list(self, ids=None, name=None, ename=None,
                              order_by='id', order_dir=None, offset=None,
                              limit=None, use_cache=False, show_header=True):
        """
        Получить коллекцию георайонов

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов георайонов
        name : str or list of str
            Поиск по имени георайона
        ename : str or list of str
            Поиск по англоязычному имени георайона
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame с георайонами (id, name, ename)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='geo_district_list', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_is_prime_time(self, ids=None, name=None, ename=None,
                              order_by='id', order_dir=None, offset=None,
                              limit=None, use_cache=False, show_header=True):
        """
        Получить список значений прайм-тайм

        Parameters
        ----------
        ids : str or list of str
            Поиск по списку идентификаторов значений прайм-тайм
        name : str or list of str
            Поиск по имени значений прайм-тайм
        ename : str or list of str
            Поиск по англоязычному имени значений прайм-тайм
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame со значениями прайм-тайм (id, name)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='is_prime_time', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')
    
    def get_has_qr_code(self, ids=None, name=None, ename=None,
                              order_by='id', order_dir=None, offset=None,
                              limit=None, use_cache=False, show_header=True):
        """
        Получить список значений наличия QR-кода 
        
        Parameters
        ----------
        ids : str or list of str
            Поиск по списку значений наличия QR-кода
        name : str or list of str
            Поиск по имени наличия QR-кода
        ename : str or list of str
            Поиск по англоязычному имени наличия QR-кода
        order_by : string, default 'id'
            Поле, по которому происходит сортировка
        order_dir : string
            Направление сортировки данных
        offset : int
            Смещение от начала набора отобранных данных
        limit : int
            Количество записей в возвращаемом наборе данных
        use_cache : bool
            Использовать кэширование
        show_header : bool
            Вывод информации о количестве загруженных записей

        Returns
        -------
        DataFrame
            DataFrame со значениями наличия QR-кода (id, name)
        """
        search_params = {'orderBy': order_by, 'orderDir': order_dir}
        body_params = {"id": ids, "name": name, "ename": ename}
        
        df = self._get_dict(entity_name='has_qr_code', search_params=search_params,
                            body_params=body_params, offset=offset, limit=limit,
                            use_cache=use_cache, show_header=show_header)
        return df.reindex(columns=['id', 'name', 'ename'], fill_value='')

    def get_availability_period(self, order_by='name', order_dir=None, offset=0, limit=1000):
        """
        Получить доступный период

        Parameters
        ----------

        order_by : string, default 'name'
            Поле, по которому происходит сортировка

        order_dir : string
            Направление сортировки данных. Возможные значения ASC - по возрастанию и DESC - по убыванию.

        offset : int
            Смещение от начала набора отобранных данных.
            Используется в связке с параметром 'limit': в случае использования одного параметра,
            другой также должен быть задан.

        limit : int
            Количество записей в возвращаемом наборе данных.
            Используется в связке с параметром 'offset': в случае использования одного параметра,
            другой также должен быть задан.
            Если смещение не требуется, то в 'offset' может быть передан 0.

        Returns
        -------
        data : DataFrame

            DataFrame с доступным периодом
        """

        search_params = {
            'orderBy': order_by,
            'orderDir': order_dir
        }

        body_params = {
        }

        url = self._urls['availability_period']
        query_dict = search_params
        if offset is not None and limit is not None:
            query_dict['offset'] = offset
            query_dict['limit'] = limit

        query = self._get_query(query_dict)
        if query is not None or len(query) > 0:
            url += query

        post_data = self._get_post_data(body_params)

        data = self.msapi_network.send_raw_request(
            'get', url, data=post_data)

        json_data = json.loads(data)

        # извлекаем все заголовки столбцов
        res_headers = []
        for item in json_data:
            for k, _ in item.items():
                if k not in res_headers:
                    res_headers.append(k)

        # инициализируем списки данных столбцов
        res = {}
        for h in res_headers:
            res[h] = []

        # наполняем найденные столбцы значениями
        for item in json_data:
            for h in res_headers:
                if h in item.keys():
                    res[h].append(item[h])
                else:
                    res[h].append('')

        return pd.DataFrame(res)
    
    def get_units(self):
        """
        Получить списки доступных атрибутов всех отчетов:
        - статистик
        - срезов
        - фильтров

        Returns
        -------
        info : dict
            Словарь с доступными списками
        """
        units = self.msapi_network.send_request(
            'get', self._urls['kit'], use_cache=False)

        result = {}
        for unit in units:
            if 'reports' in unit:
                for report in unit['reports']:
                    stats = []
                    slices = []
                    filters = []
                    for media_type in report['mediaTypes']:
                        if 'statistics' in media_type:
                            for i in media_type['statistics']:
                                if i['name'] not in stats:
                                    stats.append(i['name'])
                        if 'slices' in media_type:
                            for i in media_type['slices']:
                                if i['name'] not in slices:
                                    slices.append(i['name'])
                        if 'filters' in media_type:
                            for i in media_type['filters']:
                                if i['name'] not in filters:
                                    filters.append(i['name'])
                        if str(unit['id']) not in result:
                            result[str(unit['id'])] = {
                                report['name']: {
                                    'statistics': stats,
                                    'slices': slices,
                                    'filters': filters
                                }
                            }
                        else:
                            result[str(unit['id'])][report['name']] = {
                                'statistics': stats,
                                'slices': slices,
                                'filters': filters
                            }
        return result
    
    def get_monitoring_unit(self, kit_id=1):
        """
        Получить списки доступных атрибутов отчета Мониторинг:
        - статистик
        - срезов
        - фильтров

        Returns
        -------
        info : dict
            Словарь с доступными списками

        kit_id : int
            Id набора данных. Значение по умолчанию 1
        """
        
        if  str(kit_id) not in self.units:
            print(f"Недоступны данные для kit_id={str(kit_id)}. Проверьте заданный kit_id")
        else:
            return self.units.get(str(kit_id)).get('MONITORING')
    
    def get_adsample_unit(self, kit_id=1):
        """
        Получить списки доступных атрибутов отчета креативов:
        - статистик
        - срезов
        - фильтров

        Returns
        -------
        info : dict
            Словарь с доступными списками

        kit_id : int
            Id набора данных. Значение по умолчанию 1
        """
        
        if  str(kit_id) not in self.units:
            print(f"Недоступны данные для kit_id={str(kit_id)}. Проверьте заданный kit_id")
        else:
            return self.units.get(str(kit_id)).get('ADSAMPLE')