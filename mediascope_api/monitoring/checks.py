"""
Monitoring Task Checker module
"""
import difflib as dl
from . import catalogs
from ..core import sql

class MonitoringTaskChecker:
    """
    Класс для проверки заданий на соответствие Monitoring
    """
    def __new__(cls, cats: catalogs.MonitoringCats, *args, **kwargs):
        if not hasattr(cls, 'instance'):
            cls.instance = super(MonitoringTaskChecker, cls).__new__(cls, *args)
        return cls.instance

    def __init__(self, cats: catalogs.MonitoringCats, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.cats = cats
        self.task_types = {}
        self.check_list = {
            'task_type': {
                'types': [str], 'msg': 'Неверно задан тип задачи\n' +
                f'Допустимые варианты: "{", ".join(self.task_types.keys())}\n"'
                },
            'date_filter': {'types': [list], 'msg': 'Период должен быть задан, формат: ' +
                                                    '[("YYYY-MM-DD", "YYYY-MM-DD")]\n'},
            'date_filter_item': {'types': [tuple], 'msg': 'Диапазон дат внутри периода должен быть задан как tuple,' +
                                                          'формат: [("YYYY-MM-DD", "YYYY-MM-DD")] \n'},
            'ad_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по рекламным объявлениям.\n'},
            'ad_issue_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по выпускам рекламы.\n'},
            'ad_slogan_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по слоганам рекламы.\n'},
            'ad_style_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по стилям рекламы.\n'},
            'ad_type_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по типам рекламы.\n'},
            'advertiser_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по рекламодателям.\n'},
            'age_restriction_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по возрастным ограничениям.\n'},
            'campaign_type_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по типам кампаний.\n'},
            'creative_link_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по креативным ссылкам.\n'},
            'date_type_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по типам дат.\n'},
            'distribution_type_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по типам распространения.\n'},
            'geo_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по географическому положению.\n'},
            'image_search_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по поиску изображений.\n'},
            'media_carrier_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по медиа-носителям.\n'},
            'media_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по медиа.\n'},
            'outdoor_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по наружной рекламе.\n'},
            'product_brand_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по брендам продукции.\n'},
            'product_category_l1_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по категории продукции (уровень 1).\n'},
            'product_category_l2_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по категории продукции (уровень 2).\n'},
            'product_category_l3_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по категории продукции (уровень 3).\n'},
            'product_category_l4_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по категории продукции (уровень 4).\n'},
            'product_model_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по моделям продукции.\n'},
            'product_subbrand_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по суббрендам продукции.\n'},
            'slogan_filter': {'types': [str, dict], 'msg': 'Неверно задан фильтр по слоганам.\n'},
            'statistics': {'types': [list], 'msg': 'Не заданы статистики для задания.\n'},
        }
        self.error_text = ''

    def _check_filter(self, name, obj):
        if name not in self.check_list:
            return False
        if obj:
            if type(obj) not in self.check_list[name]['types']:
                self.error_text += self.check_list[name]['msg']
                return False
            if len(obj) == 0:
                self.error_text += self.check_list[name]['msg']
                return False
        return True

    def _check_filter_units(self, task_type, name, obj):
        result = True
        if obj:
            units = sql.sql_to_units(obj)
            for u in units:
                if u not in self.task_types[task_type]['filters']:
                    result = False
                    self.error_text += f'Неизвестная переменная "{u}" в фильтре "{name}". '
                    probably_matches = dl.get_close_matches(u, self.task_types[task_type]['filters'], n=3)
                    if len(probably_matches) > 0:
                        matches = '" или "'.join(probably_matches)
                        self.error_text += f'Возможно соответствует "{matches}".\n'
        return result

    def check_task(self, task_type, ad_filter=None, 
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
                    slogan_filter=None, slices=None, statistics=None, sortings=None, kit_id=None):
        """
        Проверка задания на соответствие Monitoring API
        """

        self.task_types = {
            'monitoring': self.cats.get_monitoring_unit(kit_id),
            'adsample': self.cats.get_adsample_unit(kit_id),
        }

        self.error_text = ''

        self._check_filter('task_type', task_type)

        if self._check_filter('date_filter', date_filter):
            for r in date_filter:
                self._check_filter('date_filter_item', r)

        if self._check_filter('ad_filter', ad_filter):
            self._check_filter_units(task_type, 'ad_filter', ad_filter)

        if self._check_filter('ad_issue_filter', ad_issue_filter):
            self._check_filter_units(task_type, 'ad_issue_filter', ad_issue_filter)

        if self._check_filter('ad_slogan_filter', ad_slogan_filter):
            self._check_filter_units(task_type, 'ad_slogan_filter', ad_slogan_filter)

        if self._check_filter('ad_style_filter', ad_style_filter):
            self._check_filter_units(task_type, 'ad_style_filter', ad_style_filter)

        if self._check_filter('ad_type_filter', ad_type_filter):
            self._check_filter_units(task_type, 'ad_type_filter', ad_type_filter)

        if self._check_filter('advertiser_filter', advertiser_filter):
            self._check_filter_units(task_type, 'advertiser_filter', advertiser_filter)

        if self._check_filter('age_restriction_filter', age_restriction_filter):
            self._check_filter_units(task_type, 'age_restriction_filter', age_restriction_filter)

        if self._check_filter('campaign_type_filter', campaign_type_filter):
            self._check_filter_units(task_type, 'campaign_type_filter', campaign_type_filter)

        if self._check_filter('creative_link_filter', creative_link_filter):
            self._check_filter_units(task_type, 'creative_link_filter', creative_link_filter)

        if self._check_filter('date_type_filter', date_type_filter):
            self._check_filter_units(task_type, 'date_type_filter', date_type_filter)

        if self._check_filter('distribution_type_filter', distribution_type_filter):
            self._check_filter_units(task_type, 'distribution_type_filter', distribution_type_filter)

        if self._check_filter('geo_filter', geo_filter):
            self._check_filter_units(task_type, 'geo_filter', geo_filter)

        if self._check_filter('image_search_filter', image_search_filter):
            self._check_filter_units(task_type, 'image_search_filter', image_search_filter)

        if self._check_filter('media_carrier_filter', media_carrier_filter):
            self._check_filter_units(task_type, 'media_carrier_filter', media_carrier_filter)

        if self._check_filter('media_filter', media_filter):
            self._check_filter_units(task_type, 'media_filter', media_filter)

        if self._check_filter('outdoor_filter', outdoor_filter):
            self._check_filter_units(task_type, 'outdoor_filter', outdoor_filter)

        if self._check_filter('product_brand_filter', product_brand_filter):
            self._check_filter_units(task_type, 'product_brand_filter', product_brand_filter)

        if self._check_filter('product_category_l1_filter', product_category_l1_filter):
            self._check_filter_units(task_type, 'product_category_l1_filter', product_category_l1_filter)

        if self._check_filter('product_category_l2_filter', product_category_l2_filter):
            self._check_filter_units(task_type, 'product_category_l2_filter', product_category_l2_filter)

        if self._check_filter('product_category_l3_filter', product_category_l3_filter):
            self._check_filter_units(task_type, 'product_category_l3_filter', product_category_l3_filter)

        if self._check_filter('product_category_l4_filter', product_category_l4_filter):
            self._check_filter_units(task_type, 'product_category_l4_filter', product_category_l4_filter)

        if self._check_filter('product_model_filter', product_model_filter):
            self._check_filter_units(task_type, 'product_model_filter', product_model_filter)

        if self._check_filter('product_subbrand_filter', product_subbrand_filter):
            self._check_filter_units(task_type, 'product_subbrand_filter', product_subbrand_filter)

        if self._check_filter('slogan_filter', slogan_filter):
            self._check_filter_units(task_type, 'slogan_filter', slogan_filter)

        if slices is not None:
            if not isinstance(slices, list):
                self.error_text += 'Неверно заданы срезы (slices).\n'
            else:
                for s in slices:
                    if not isinstance(s, str):
                        self.error_text += f'Неверно задан срез (slices): {s}.\n'

        if sortings is not None:
            if not isinstance(sortings, dict):
                self.error_text += 'Некорректный тип параметра sortings: допускается тип - dict.\n'

        if len(self.error_text) > 0:
            print('Ошибка при формировании задания')
            print(self.error_text)
            return False
        else:
            return True

    def check_units_in_task(self, task_type, tsk):
        """
        Проверяет юниты в задании на соответствие типу задания
        """
        error_text = ''

        if isinstance(tsk['statistics'], list):
            for s in tsk['statistics']:
                if s not in self.task_types[task_type]['statistics']:
                    error_text += f'Неизвестная статистика "{s}". '
                    probably_matches = dl.get_close_matches(s, self.task_types[task_type]['statistics'], n=3)
                    if len(probably_matches) > 0:
                        matches = '" или "'.join(probably_matches)
                        error_text += f'Возможно соответствует "{matches}".\n'
        if isinstance(tsk['filter'], list):
            for filter_name in tsk['filter']:
                error_text = self.check_units(f'фильтрах {filter_name}', filter_name,
                                              self.task_types[task_type]['filters'],
                                              error_text)
        if task_type != 'consumption-target':
            if isinstance(tsk['slices'], list):
                avl_slices = self.get_avl_slices(task_type)
                for slice_name in tsk['slices']:
                    if slice_name not in avl_slices:
                        error_text += f'Недопустимое название среза: "{slice_name}". '
                        probably_matches = dl.get_close_matches(slice_name, avl_slices, n=3)
                        if len(probably_matches) > 0:
                            matches = '" или "'.join(probably_matches)
                            error_text += f'Возможно соответствует "{matches}".\n'
        if 'sorting' in tsk.keys():
            avl_cols = tsk['statistics'] + tsk['slices']
            avaliable = '", "'.join(avl_cols)
            for i in tsk["sorting"]['sortingUnits']:
                if i['unit'] not in avl_cols:
                    error_text += f"Cортировка по {i['unit']} невозможна, так как этого элемента "
                    error_text += f"нет среди заданных срезов и статистик: {avaliable}.\n"

                if i["direction"] not in(['ASC','DESC']):
                    error_text += f"Недопустимое значение в параметре sortings: {i['direction']}, "
                    error_text += "допустимые значения: 'ASC','DESC'.\n"

        if len(error_text) > 0:
            print('Ошибка при формировании задания')
            print(error_text)
            return False
        else:
            return True

    def get_units(self, units, obj):
        """
        Получает все юниты из задания
        """
        if isinstance(obj, dict):
            for k, v in obj.items():
                if type(v) in [dict, list]:
                    self.get_units(units, v)
                elif isinstance(v, str):
                    if str(k) == 'unit':
                        units.append(v)
        elif isinstance(obj, list):
            for v in obj:
                self.get_units(units, v)

    @staticmethod
    def check_units(task_item_name, task_units, avl_units, error_text):
        """
        Проверяет юниты в задании на соответствие типу задания
        """
        for unit in task_units:
            if unit not in avl_units:
                error_text += f'Недопустимое название атрибута: "{unit}" в {task_item_name}'
                probably_matches = dl.get_close_matches(unit, avl_units, n=3)
                if len(probably_matches) > 0:
                    matches = '" или "'.join(probably_matches)
                    error_text += f'Возможно соответствует "{matches}".\n'
        return error_text

    def get_avl_slices(self, task_type):
        """
        Получает доступные срезы для задания
        """
        return self.task_types[task_type]['slices']

    def get_avl_stats(self, task_type):
        """
        Получает доступные статистики для задания
        """
        return self.task_types[task_type]['statistics']
