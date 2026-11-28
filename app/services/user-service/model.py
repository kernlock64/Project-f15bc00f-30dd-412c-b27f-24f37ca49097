from db_init import Base
from sqlalchemy import DateTime, Text
from geoalchemy2 import Geometry
from geoalchemy2.shape import to_shape
from datetime import datetime
from sqlalchemy.orm import Mapped, mapped_column

class CustomersDB(Base):
    __tablename__ = "user-service-customers"

    id: Mapped[str] = mapped_column(Text, primary_key=True, nullable=False)
    username: Mapped[str] = mapped_column(Text, nullable=False)
    email: Mapped[str] = mapped_column(Text, nullable=False)
    image: Mapped[str] = mapped_column(Text, nullable=False)
    date_created: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    full_name: Mapped[str] = mapped_column(Text)

class ProdDB(Base):
    __tablename__ = "user-service-prod"

    id: Mapped[str] = mapped_column(Text, primary_key=True, nullable=False)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    email: Mapped[str] = mapped_column(Text, nullable=False)
    image: Mapped[str] = mapped_column(Text, nullable=False)
    date_created: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    telephone: Mapped[str] = mapped_column(Text)
    coordinates: Mapped[str] = mapped_column(
        Geometry(geometry_type='POINT', srid=4326, spatial_index=True)
    )
    address: Mapped[str] = mapped_column(Text)
    description: Mapped[str] = mapped_column(Text)
    delivery_description: Mapped[str] = mapped_column(Text)
    full_name: Mapped[str] = mapped_column(Text)

    @property
    def coordinate(self):
        if not self.coordinates:
            return None
        coordinate = to_shape(self.coordinates)
        return coordinate.x, coordinate.y