import json
from neo4j import GraphDatabase, exceptions
from collections import deque
import os
from dotenv import load_dotenv

# 加载环境变量
load_dotenv()

# Neo4j连接配置
NEO4J_URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "Tsj050919")

# 文件路径（修改为实际文件名称）
TREATS_JSON_PATH = "E:/3ban12extracted_triples_consensus/treats.json"  # 疾病与药物的治疗关系
COMPLICATIONS_JSON_PATH = "E:/3ban12extracted_triples_consensus/treats_complication.json"  # 并发症与药物的治疗关系

class DrugRecommendationSystem:
    def __init__(self, uri, user, password):
        """初始化Neo4j连接"""
        self.driver = GraphDatabase.driver(uri, auth=(user, password))
        
    def close(self):
        """关闭数据库连接"""
        self.driver.close()
        
    def clear_database(self):
        """清空数据库（用于测试）"""
        with self.driver.session() as session:
            session.run("MATCH (n) DETACH DELETE n")
        print("数据库已清空")
        
    def json_to_triples(self, json_path):
        """
        将JSON文件转换为增强三元组（包含关系属性）
        
        参数:
            json_path: JSON文件路径
            
        返回:
            三元组列表 (主体, 关系, 客体, 属性字典)
        """
        try:
            with open(json_path, 'r', encoding='utf-8') as f:
                data = json.load(f)
                
            triples = []
            for item in data:
                # 从JSON结构中提取必要字段（根据实际文件结构调整）
                head = item.get('head')
                relation = item.get('relation')
                tail = item.get('tail')
                
                # 提取额外属性
                props = {
                    'confidence_count': item.get('confidence_count', 0),
                    'patient_id': item.get('patient_id', -1),
                    'head_status': item.get('head_status', ''),
                    'tail_status': item.get('tail_status', '')
                }
                
                if head and relation and tail:
                    triples.append((head, relation, tail, props))
                    
            print(f"从{json_path}解析出{len(triples)}个三元组")
            return triples
        except Exception as e:
            print(f"解析JSON文件出错: {str(e)}")
            return []
            
    def create_medical_graph(self, triples, layer_name, source_label, target_label):
        """
        创建医疗知识图谱（增强版）
        
        参数:
            triples: 增强三元组列表 (主体, 关系, 客体, 属性)
            layer_name: 图层名称
            source_label: 源节点标签（如Disease/Complication）
            target_label: 目标节点标签（如Drug）
        """
        with self.driver.session() as session:
            # 批量处理提高效率
            for head, relation, tail, props in triples:
                # 创建源节点（带属性）
                session.run(
                    f"""
                    MERGE (s:{layer_name}:{source_label} {{name: $head}})
                    SET s.layer = $layer,
                        s.status = $head_status
                    """,
                    head=head, 
                    layer=layer_name,
                    head_status=props['head_status']
                )
                
                # 创建目标节点（带属性）
                session.run(
                    f"""
                    MERGE (t:{layer_name}:{target_label} {{name: $tail}})
                    SET t.layer = $layer,
                        t.status = $tail_status
                    """,
                    tail=tail, 
                    layer=layer_name,
                    tail_status=props['tail_status']
                )
                
                # 创建带属性的关系
                session.run(
                    f"""
                    MATCH (s:{layer_name}:{source_label} {{name: $head}}),
                          (t:{layer_name}:{target_label} {{name: $tail}})
                    MERGE (s)-[r:{relation} {{
                        layer: $layer,
                        confidence: $confidence,
                        patient_id: $patient_id
                    }}]->(t)
                    """,
                    head=head, 
                    tail=tail, 
                    relation=relation,
                    layer=layer_name,
                    confidence=props['confidence_count'],
                    patient_id=props['patient_id']
                )
        print(f"{layer_name}图层创建完成，包含{len(triples)}个关系")
        
    def connect_layers(self):
        """以药物为核心连接两个图层，增加权重属性"""
        with self.driver.session() as session:
            # 匹配两个图层中的相同药物并建立连接，计算连接强度
            session.run("""
                MATCH (d1:Treatment_Layer:Drug), (d2:Complication_Layer:Drug)
                WHERE d1.name = d2.name
                MERGE (d1)-[r:CONNECTS]->(d2)
                SET r.strength = COUNT { (d1)<-[:treats]-() } + COUNT { (d2)<-[:treats_complication]-() },
                r.desc = "同一药物跨图层连接"
            """)
        print("两层图已通过药物节点连接")
        
        
    def bfs_treatment(self, start_disease, topk=5):
        """疾病治疗关系层的广度优先遍历（考虑置信度）"""
        visited = set()
        queue = deque()
        results = []
        
        with self.driver.session() as session:
            # 找到起始疾病节点
            disease_node = session.run("""
                MATCH (d:Treatment_Layer:Disease {name: $name})
                RETURN d.name AS name
            """, name=start_disease).single()
            
            if not disease_node:
                print(f"未找到疾病节点: {start_disease}")
                return []
                
            queue.append((disease_node["name"], 0))  # (节点名, 距离)
            
            while queue and len(results) < topk:
                current_node, depth = queue.popleft()
                
                if current_node in visited:
                    continue
                visited.add(current_node)
                
                # 查询当前节点的关联药物（按置信度排序）
                relations = session.run("""
                    MATCH (n)-[r:treats]->(m:Drug)
                    WHERE n.name = $current_node
                    RETURN m.name AS drug_name, r.confidence AS confidence
                    ORDER BY r.confidence DESC
                """, current_node=current_node).data()
                
                for rel in relations:
                    drug = rel["drug_name"]
                    if drug not in results:
                        results.append(drug)
                        if len(results) >= topk:
                            break
                            
                # 查询当前节点的其他关联疾病（用于扩展遍历）
                next_nodes = session.run("""
                    MATCH (n)-[*1]->(m:Disease)
                    WHERE n.name = $current_node AND NOT m.name IN $visited
                    RETURN m.name AS name
                """, current_node=current_node, visited=list(visited)).data()
                
                for node in next_nodes:
                    queue.append((node["name"], depth + 1))
                    
        return results[:topk]
        
    # 其他方法（dfs_complication, hybrid_recommendation, calculate_recall）保持不变
        
    def dfs_complication(self, start_complication, topk=5):
        """并发症关系层的深度优先遍历（考虑置信度）"""
        visited = set()
        stack = []
        results = []
        
        with self.driver.session() as session:
            # 找到起始并发症节点
            comp_node = session.run("""
                MATCH (c:Complication_Layer:Complication {name: $name})
                RETURN c.name AS name
            """, name=start_complication).single()
            
            if not comp_node:
                print(f"未找到并发症节点: {start_complication}")
                return []
                
            stack.append((comp_node["name"], 0))  # (节点名, 深度)
            
            while stack and len(results) < topk:
                current_node, depth = stack.pop()
                
                if current_node in visited:
                    continue
                visited.add(current_node)
                
                # 查询当前节点的关联药物（按置信度排序）
                relations = session.run("""
                    MATCH (n)-[r:treats_complication]->(m:Drug)
                    WHERE n.name = $current_node
                    RETURN m.name AS drug_name, r.confidence AS confidence
                    ORDER BY r.confidence DESC
                """, current_node=current_node).data()
                
                for rel in relations:
                    drug = rel["drug_name"]
                    if drug not in results:
                        results.append(drug)
                        if len(results) >= topk:
                            break
                            
                # 查询当前节点的其他关联并发症（用于扩展遍历）
                next_nodes = session.run("""
                    MATCH (n)-[*1]->(m:Complication)
                    WHERE n.name = $current_node AND NOT m.name IN $visited
                    RETURN m.name AS name
                """, current_node=current_node, visited=list(visited)).data()
                
                # 逆序添加，保证深度优先的顺序
                for node in reversed(next_nodes):
                    stack.append((node["name"], depth + 1))
                    
        return results[:topk]


def main():
    # 初始化系统
    system = DrugRecommendationSystem(NEO4J_URI, NEO4J_USER, NEO4J_PASSWORD)
    
    try:
        # 1. 清空数据库（测试时使用）
        system.clear_database()
        
        # 2. 解析JSON文件为增强三元组（不再需要传入关系类型，从数据中提取）
        treatment_triples = system.json_to_triples(TREATS_JSON_PATH)
        complication_triples = system.json_to_triples(COMPLICATIONS_JSON_PATH)
        
        # 3. 构建知识图谱
        system.create_medical_graph(
            treatment_triples, 
            "Treatment_Layer", 
            "Disease", 
            "Drug"
        )
        
        system.create_medical_graph(
            complication_triples, 
            "Complication_Layer", 
            "Complication", 
            "Drug"
        )
        
        # 4. 连接两层图
        system.connect_layers()
        
        # 5. 测试推荐功能（更新测试用例以匹配实际数据）
        test_cases = [
            {
                "disease": "甲状腺功能减退",
                "complication": "桥本氏病",
                "actual_drugs": ["左甲状腺素钠片", "甲钴胺"]  # 匹配treats.json中的实际药物名称
            },
            {
                "disease": "2型糖尿病",
                "complication": "糖尿病周围神经病变",
                "actual_drugs": ["二甲双胍", "阿卡波糖", "甘精胰岛素", "依帕司他"]
            }
        ]
        
        with open("test_cases.json", "r", encoding="utf-8") as f:
            test_cases = json.load(f)  # 加载包含正确答案的测试用例
            
        # 执行测试并计算召回率
        total_recall = 0.0
        for i, test_case in enumerate(test_cases):
            print(f"\n测试用例 {i+1}:")
            print(f"疾病: {test_case['disease']}, 并发症: {test_case['complication']}")
            
            # 获取推荐结果
            recommended = system.hybrid_recommendation(
                test_case["disease"], 
                test_case["complication"], 
                topk=5
            )
            
            # 计算召回率（传入从文件读取的正确答案）
            recall = system.calculate_recall(recommended, test_case["actual_drugs"])
            total_recall += recall
            print(f"推荐药物: {recommended}")
            print(f"实际药物（正确答案）: {test_case['actual_drugs']}")
            print(f"召回率: {recall:.2f}")
            
        # 计算平均召回率
        if test_cases:
            avg_recall = total_recall / len(test_cases)
            print(f"\n平均召回率: {avg_recall:.2f}")
            
    except exceptions.Neo4jError as e:
        print(f"Neo4j操作错误: {str(e)}")
    except Exception as e:
        print(f"发生错误: {str(e)}")
    finally:
        # 关闭连接
        system.close()


if __name__ == "__main__":
    main()
