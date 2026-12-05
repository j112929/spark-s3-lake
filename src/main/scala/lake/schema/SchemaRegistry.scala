package lake.schema

import org.apache.spark.sql.types.StructType

final case class SchemaRegistry(schemas: Map[String, StructType] = Map.empty) {
  def register(name: String, schema: StructType): SchemaRegistry = {
    require(schema.nonEmpty && schema.fieldNames.distinct.length == schema.length,
      "Schema requires unique column names")
    schemas.get(name).foreach { previous =>
      require(SchemaRegistry.compatible(previous, schema), s"Incompatible evolution: $name")
    }
    copy(schemas = schemas.updated(name, schema))
  }

  def apply(name: String): StructType = schemas(name)
}

object SchemaRegistry {
  def compatible(previous: StructType, next: StructType): Boolean =
    next.length >= previous.length &&
      previous.zip(next.take(previous.length)).forall { case (oldField, newField) =>
        oldField.name == newField.name && oldField.dataType == newField.dataType &&
          (!oldField.nullable || newField.nullable)
      } && next.drop(previous.length).forall(_.nullable)
}
