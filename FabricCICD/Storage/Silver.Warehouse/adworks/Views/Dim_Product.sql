CREATE   VIEW [adworks].[Dim_Product] AS
SELECT 
    p.*, psc.Subcategory as 'SubCategory', pc.Category as 'ProdCategoryLiveDEMO'
FROM adworks.Product p
LEFT JOIN adworks.ProductSubCategory psc on p.ProductSubcategoryKey = psc.ProductSubcategoryKey
LEFT JOIN adworks.ProductCategory pc on psc.ProductCategoryKey = pc.ProductCategoryKey
where 1 = 1

GO