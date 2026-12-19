use jai_semantic_model::DataImage;

use super::image_functions::ResolvedImageFunction;
use super::*;

#[derive(Clone)]
pub(super) struct ImagePlacementRequest {
    pub(super) described: Vec<(String, ReflectionRecord)>,
    pub(super) functions: BTreeMap<u64, ResolvedImageFunction>,
    pub(super) kind: ImagePlacementKind,
}

/// How reflection records select and publish storage in the runtime registry.
#[derive(Clone, PartialEq, Eq)]
pub(super) enum ReflectionPlacement {
    Runtime,
    /// Exact graph, with the symbols issued by this activation’s execution authority.
    SelectedRecords(std::collections::BTreeSet<String>),
    Published,
}

impl ReflectionPlacement {
    pub(super) fn has_published_symbols(&self) -> bool {
        matches!(self, Self::Published)
    }
}

#[derive(Clone)]
pub(super) enum ImagePlacementKind {
    Symbols {
        type_info_imports: HashMap<String, PlacedImageValue>,
        arrays: HashMap<String, u64>,
    },
    Reflection {
        authorities: HashMap<String, memory::TypeValueAuthority>,
        placement: ReflectionPlacement,
        arrays: HashMap<String, u64>,
    },
}

impl ImagePlacementRequest {
    fn authorities(&self) -> Option<&HashMap<String, memory::TypeValueAuthority>> {
        match &self.kind {
            ImagePlacementKind::Symbols { .. } => None,
            ImagePlacementKind::Reflection { authorities, .. } => Some(authorities),
        }
    }

    pub(super) fn arrays(&self) -> &HashMap<String, u64> {
        match &self.kind {
            ImagePlacementKind::Symbols { arrays, .. }
            | ImagePlacementKind::Reflection { arrays, .. } => arrays,
        }
    }

    fn existing(
        &self,
        metadata: &registry::Metadata,
        roots: &HashMap<String, PlacedImageValue>,
        symbol: &str,
    ) -> Option<PlacedImageValue> {
        match &self.kind {
            ImagePlacementKind::Symbols {
                type_info_imports, ..
            } => type_info_imports
                .get(symbol)
                .or_else(|| metadata.symbols.get(symbol))
                .cloned(),
            ImagePlacementKind::Reflection {
                placement, arrays, ..
            } => roots.get(symbol).cloned().or_else(|| {
                (placement.has_published_symbols() || arrays.contains_key(symbol))
                    .then(|| metadata.symbols.get(symbol).cloned())
                    .flatten()
            }),
        }
    }
}

enum ImagePreflight {
    Ready(HashMap<String, PlacedImageValue>),
    Pending {
        aliases: HashMap<String, String>,
        sites: std::collections::BTreeSet<u64>,
    },
}

impl Machine {
    /// Borrow the issuer's bytes through placement, including the reuse check.
    /// Only a query forwarded to another execution owner must own a copy.
    pub(super) fn place_image_request(
        &mut self,
        image: &DataImage,
        request: &ImagePlacementRequest,
    ) -> Result<HashMap<String, PlacedImageValue>, Fault> {
        let index = image.storage_index().map_err(Fault::new)?;
        let plan = self.preflight_image(&index, request)?;
        self.finish_image(&index, request, plan)
    }

    /// Private descriptor children have no published symbol. Only placement
    /// knows whether this exact, fully issued image needs any new bindings.
    pub(super) fn initialize_image_request(
        &mut self,
        index: &DataImageIndex<'_>,
        mut request: ImagePlacementRequest,
        image: &Image<'_>,
        providers: &[jai_jir::SelectedForeignUse],
        budget: Option<&crate::VmExecutionBudget>,
        output: Option<LoaderOutput>,
    ) -> Result<Option<Outcome>, Fault> {
        let plan = self.preflight_image(index, &request)?;
        if let ImagePreflight::Pending { sites, .. } = &plan
            && !providers.is_empty()
            && !sites.is_empty()
        {
            if let Some(exit) = self.resolve_image_foreign(
                sites,
                image,
                providers,
                budget,
                output,
                &mut request.functions,
            )? {
                return Ok(Some(exit));
            }
            self.reconcile_roots();
        }
        self.finish_image(index, &request, plan)?;
        Ok(None)
    }

    fn preflight_image(
        &self,
        index: &DataImageIndex<'_>,
        request: &ImagePlacementRequest,
    ) -> Result<ImagePreflight, Fault> {
        let image = index.image();
        if matches!(request.kind, ImagePlacementKind::Symbols { .. })
            && image.bytes.is_empty()
            && image.roots.is_empty()
            && image.allocations.is_empty()
            && image.relocations.is_empty()
        {
            return Ok(ImagePreflight::Ready(HashMap::default()));
        }
        let no_authorities = HashMap::default();
        let aliases = reflection_allocation_aliases(
            index,
            &request.described,
            request.authorities().unwrap_or(&no_authorities),
        )?;
        let sites = {
            let mut metadata = self.metadata();
            let mut roots = self.image_request_roots(request, &metadata, &aliases, index)?;
            if matches!(request.kind, ImagePlacementKind::Symbols { .. })
                && self.reuse_data_roots(index, &mut metadata)?
            {
                let placed = image
                    .allocations
                    .iter()
                    .map(|allocation| allocation.symbol.as_str())
                    .chain(image.roots.iter().map(|root| root.symbol.as_str()))
                    .filter_map(|symbol| {
                        metadata
                            .symbols
                            .get(symbol)
                            .map(|placement| (symbol.to_owned(), placement.clone()))
                    })
                    .collect();
                return Ok(ImagePreflight::Ready(placed));
            }
            if let ImagePlacementKind::Reflection {
                authorities,
                placement,
                arrays,
            } = &request.kind
                && arrays
                    .keys()
                    .all(|symbol| metadata.symbols.contains_key(symbol))
                && roots.len() == request.described.len()
                && image.allocations.iter().all(|a| a.carrier.is_none())
                && roots.values().all(|root| root.reflection.is_some())
            {
                self.memory.bind_type_values(
                    authorities
                        .iter()
                        .map(|(symbol, authority)| (&roots[symbol].storage, authority.clone())),
                )?;
                Self::bind_type_info_placements(
                    &mut metadata,
                    &request.described,
                    &mut roots,
                    placement,
                );
                return Ok(ImagePreflight::Ready(roots));
            }
            image_functions::new_function_sites(index, |symbol| {
                aliases.contains_key(symbol)
                    || request
                        .existing(&metadata, &roots, symbol)
                        .is_some_and(|root| {
                            !roots.contains_key(symbol)
                                || !root.needs_reflection_contents(&self.memory)
                        })
            })?
        };
        Ok(ImagePreflight::Pending { aliases, sites })
    }

    fn finish_image(
        &mut self,
        index: &DataImageIndex<'_>,
        request: &ImagePlacementRequest,
        plan: ImagePreflight,
    ) -> Result<HashMap<String, PlacedImageValue>, Fault> {
        let (aliases, sites) = match plan {
            ImagePreflight::Ready(roots) => return Ok(roots),
            ImagePreflight::Pending { aliases, sites } => (aliases, sites),
        };
        let image = index.image();
        let world = Arc::clone(&self.world);
        let no_authorities = HashMap::default();
        if self.creator_services.is_none() {
            for site in &sites {
                if let Some(product) = request
                    .functions
                    .get(site)
                    .and_then(ResolvedImageFunction::native_product)
                    && !self.has_procedure_value(product)
                    && let Some(client) = self.execution_client(product)?
                {
                    let reply =
                        client.query(execution_services::ExecutionQuery::ImagePlacement(
                            Arc::new((image.clone(), request.clone())),
                        ))?;
                    let execution_services::ExecutionQueryValue::Placements(placements) =
                        reply.value
                    else {
                        return Err(Fault::new(
                            "image placement returned an unexpected original-owner reply",
                        ));
                    };
                    return Ok(placements);
                }
            }
        }
        let functions = self.prepare_image_functions(&request.functions, &sites)?;
        let result = {
            let mut metadata = world.metadata();
            let roots = self.image_request_roots(request, &metadata, &aliases, index)?;
            if let ImagePlacementKind::Reflection { .. } = &request.kind {
                for (symbol, _) in &request.described {
                    if !roots.contains_key(symbol) && index.root(symbol).is_none() {
                        return Err(Fault::new(
                            "a Type_Info image is missing a reachable reflection record",
                        ));
                    }
                }
            }
            let symbols = match &request.kind {
                ImagePlacementKind::Symbols { .. } => image.allocations.len().saturating_add(1),
                ImagePlacementKind::Reflection { arrays, .. } => arrays.len(),
            };
            if symbols != 0 {
                metadata.symbols.try_reserve(symbols).map_err(|error| {
                    Fault::new(format!("cannot prepare image symbols: {error}"))
                })?;
            }
            let (mut placements, publication) = place_image(
                index,
                request,
                request.authorities().unwrap_or(&no_authorities),
                &aliases,
                &functions,
                &world,
                |symbol| request.existing(&metadata, &roots, symbol),
            )?;
            match &request.kind {
                ImagePlacementKind::Symbols { .. } => metadata.symbols.extend(placements.clone()),
                ImagePlacementKind::Reflection {
                    placement, arrays, ..
                } => {
                    // Publish only the validated writable roots under the same
                    // lock as symbol image placement. Never publish the local
                    // names of descriptors or their constant storage.
                    for symbol in arrays.keys() {
                        metadata
                            .symbols
                            .insert(symbol.clone(), placements[symbol].clone());
                    }
                    Self::bind_type_info_placements(
                        &mut metadata,
                        &request.described,
                        &mut placements,
                        placement,
                    );
                },
            }
            (placements, publication)
        };
        result.1.publish(self);
        Ok(result.0)
    }

    fn image_request_roots(
        &self,
        request: &ImagePlacementRequest,
        metadata: &registry::Metadata,
        aliases: &HashMap<String, String>,
        index: &DataImageIndex<'_>,
    ) -> Result<HashMap<String, PlacedImageValue>, Fault> {
        match &request.kind {
            ImagePlacementKind::Symbols { .. } => Ok(HashMap::default()),
            ImagePlacementKind::Reflection {
                authorities,
                placement,
                arrays,
            } => {
                for (name, &size) in arrays {
                    if let Some(p) = metadata.symbols.get(name) {
                        p.storage.validate_image_allocation(
                            self.memory.domain(),
                            index.allocation(name).expect("sealed array"),
                        )?;
                        if !p.image_allocation
                            || p.reflection.is_some()
                            || !p.storage.is_literal_array(self.memory.domain(), size)?
                        {
                            return Err(Fault::new(
                                "shared literal conflicts with non-image or reflected storage",
                            ));
                        }
                    }
                }
                let mut roots = self.existing_type_info_placements(
                    metadata,
                    &request.described,
                    authorities,
                    placement,
                )?;
                for (alias, original) in aliases {
                    match (roots.get(alias), roots.get(original)) {
                        (Some(alias), Some(original))
                            if !alias.storage.same_location(&original.storage) =>
                        {
                            return Err(Fault::new(
                                "a Type_Info image aliases different published storage",
                            ));
                        },
                        (Some(placement), None) => {
                            roots.insert(original.clone(), placement.clone());
                        },
                        _ => {},
                    }
                }
                for (alias, original) in aliases {
                    if let Some(placement) = roots.get(original) {
                        roots.insert(alias.clone(), placement.clone());
                    }
                }
                Ok(roots)
            },
        }
    }
}
